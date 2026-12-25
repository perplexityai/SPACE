//! Warm-slot creation, unscheduled-reap backoff, and `warming` / `ready` pod observation.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use futures_util::{
    FutureExt,
    stream::{self, StreamExt},
};
use k8s_openapi::api::core::v1::Pod;
use kube::{
    Api, Error as KubeError,
    api::{DeleteParams, PostParams, Preconditions},
    runtime::reflector::Store,
};
use pplx_space_cluster_pool::{
    NewPoolSlot, PoolConfig, PoolError, PoolSlot, PoolSlotCounts, PoolSlotState, WarmPoolStore,
};
use pplx_space_control_plane::controllers::substrate::kubernetes::{SandboxPodKey, SandboxPodView};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_pod::{
    NodeGroupPlacement, PodEnvironment, SANDBOX_POOL_ROLE_WARM, SandboxPodConfigValues,
};
use uuid::Uuid;

use super::node_health::{
    NodeEvictionScope, NodeHealthSnapshot, UnboundWarmingSlot, UnhealthyNodeReason,
};
use super::probe::{
    ClaimableSlotMetadata, WARM_SLOT_TEMPLATE_POLICY_TIMEOUT, claimable_slot_metadata,
    emit_promote_attempt, pod_ip_for_log, ready_slot_matches_pod,
};
use super::sweeps::{RetirementCandidate, record_unhealthy_slot_eviction};
use super::telemetry::{ConfigReconcileResult, emit_slot_gauges, panic_payload_message};
use super::{
    DEFAULT_WARMING_SLOT_TIMEOUT, FINALIZE_AFTER_K8S_MUTATION_TIMEOUT,
    MAX_WARM_SLOT_OBSERVE_CONCURRENCY, ReconcileSummary, Reconciler, TimedIoError, WarmPoolError,
    counts_after_create, is_not_found_error, reconcile_config_concurrency,
    should_delete_unready_warming_pod, timed_io_cancellable, timed_io_uncancelled,
    warm_slot_create_concurrency, warming_slot_timed_out, with_create_permit_cancellable,
    with_observe_permit_cancellable,
};
use crate::env_config::EnvConfig;
use crate::metrics::warm_pool::PromoteOutcome;
use crate::pod::{build_pool_pod, pool_pod_name, slot_network_policy};

const MIN_UNSCHEDULED_WARMING_SLOT_TIMEOUT: Duration = Duration::from_secs(10);
pub(super) const UNSCHEDULED_WARMING_TIMEOUT_ENV: &str =
    "SPACE_WARM_POOL_UNSCHEDULED_WARMING_TIMEOUT_SECS";

pub(crate) fn unscheduled_warming_slot_timeout_from(env: &EnvConfig<'_>) -> Option<Duration> {
    let raw = env.0.var_os(UNSCHEDULED_WARMING_TIMEOUT_ENV)?;
    let raw = raw.to_string_lossy();
    let min_secs = MIN_UNSCHEDULED_WARMING_SLOT_TIMEOUT.as_secs();
    let max_secs = DEFAULT_WARMING_SLOT_TIMEOUT.as_secs();
    let secs = match raw.parse::<u64>() {
        Ok(0) => return None,
        Ok(secs) => secs.clamp(min_secs, max_secs),
        Err(err)
            if *err.kind() == std::num::IntErrorKind::PosOverflow
                && raw
                    .strip_prefix('+')
                    .unwrap_or(&raw)
                    .bytes()
                    .all(|b| b.is_ascii_digit()) =>
        {
            max_secs
        }
        Err(_) => {
            tracing::warn!(
                variable = UNSCHEDULED_WARMING_TIMEOUT_ENV,
                value = %raw,
                "invalid environment value; leaving unscheduled warming slot timeout off"
            );
            return None;
        }
    };
    Some(Duration::from_secs(secs))
}

/// Post-observation slot demand budgeted in rotated priority order and created
/// concurrently by [`Reconciler::finalize_pass_creates`].
#[derive(Clone)]
pub(super) struct DeferredConfigRefill {
    pub(super) counts_before_create: PoolSlotCounts,
    pub(super) desired_creates: usize,
    /// Open slots on workers without the forward-rules label that the refill
    /// may retire and rebuild with the slot budget left after every config's
    /// `desired_creates`.
    pub(super) retire: Vec<RetirementCandidate>,
    pub(super) placement: Option<NodeGroupPlacement>,
    pub(super) environment_read_warned: bool,
    pub(super) override_now: Option<Instant>,
}

/// A deferred refill [`Reconciler::finalize_pass_creates`] granted budget to.
struct AdmittedRefill {
    idx: usize,
    config: PoolConfig,
    deferred: DeferredConfigRefill,
    env: Option<PodEnvironment>,
    egress_forward_rules: bool,
    creates: usize,
    retirements: usize,
}

#[derive(Debug, Default)]
pub(super) struct ObserveWarmingOutcome {
    pub(super) summary: ReconcileSummary,
    pub(super) bound_warming_slots: HashSet<Uuid>,
    pub(super) reaped_unscheduled_slots: usize,
}

#[derive(Debug, Default)]
struct ObserveSingleWarmingSlot {
    summary: ReconcileSummary,
    reaped_unscheduled: bool,
    retired_bound_slot: Option<Uuid>,
}

/// Per-`config.id` exponential cooldown across consecutive scheduler-`Unschedulable`
/// warming-slot reaps (`0s` after the 1st reap so `> 50%` `node-services-ready`
/// fail-open retries on the next pass, then `base * 2^(n-2)` capped at
/// `warming_slot_timeout`).
#[derive(Debug, Default)]
pub(super) struct UnscheduledReapBackoffState {
    by_config: HashMap<Uuid, ConfigUnscheduledBackoff>,
}

#[derive(Debug, Clone)]
struct ConfigUnscheduledBackoff {
    consecutive_reaps: u32,
    cooldown_until: Option<Instant>,
    created_since_last_reap: bool,
    bound_baseline: HashSet<Uuid>,
}

impl Reconciler {
    fn backoff_lock(&self) -> std::sync::MutexGuard<'_, UnscheduledReapBackoffState> {
        self.unscheduled_reap_backoff
            .lock()
            .expect("unscheduled reap backoff mutex poisoned")
    }

    pub(super) fn prune_unscheduled_reap_backoff(&self, active: &HashSet<Uuid>) {
        self.backoff_lock()
            .by_config
            .retain(|id, _| active.contains(id));
    }

    pub(super) fn record_unscheduled_reaps(
        &self,
        config: &PoolConfig,
        outcome: &ObserveWarmingOutcome,
        obs_complete: bool,
        now: Instant,
    ) {
        if outcome.reaped_unscheduled_slots == 0 {
            return;
        }
        let mut state = self.backoff_lock();
        let next_baseline = |prev: Option<&HashSet<Uuid>>| {
            let mut set = if obs_complete {
                outcome.bound_warming_slots.clone()
            } else {
                prev.cloned().unwrap_or_default()
            };
            if !obs_complete {
                set.extend(outcome.bound_warming_slots.iter().copied());
            }
            set
        };
        let entry = match state.by_config.get(&config.id) {
            None => ConfigUnscheduledBackoff {
                consecutive_reaps: 1,
                cooldown_until: None,
                created_since_last_reap: false,
                bound_baseline: next_baseline(None),
            },
            Some(prev) if prev.created_since_last_reap => {
                let consecutive_reaps = prev.consecutive_reaps.saturating_add(1);
                let cooldown = self.unscheduled_reap_cooldown(consecutive_reaps);
                if let Some(delay) = cooldown {
                    tracing::info!(
                        config_id = %config.id,
                        template = %config.template_name,
                        consecutive_unscheduled_reaps = consecutive_reaps,
                        cooldown_ms = delay.as_millis(),
                        "warm pool: backing off warming slot refills after repeated unschedulable timeouts"
                    );
                }
                ConfigUnscheduledBackoff {
                    consecutive_reaps,
                    cooldown_until: cooldown.map(|delay| now + delay),
                    created_since_last_reap: false,
                    bound_baseline: next_baseline(Some(&prev.bound_baseline)),
                }
            }
            Some(prev) => ConfigUnscheduledBackoff {
                consecutive_reaps: prev.consecutive_reaps.max(1),
                cooldown_until: prev.cooldown_until,
                created_since_last_reap: false,
                bound_baseline: next_baseline(Some(&prev.bound_baseline)),
            },
        };
        state.by_config.insert(config.id, entry);
    }

    pub(super) fn maybe_clear_unscheduled_reap_backoff(
        &self,
        config: &PoolConfig,
        outcome: &ObserveWarmingOutcome,
        obs_failed: bool,
        counts: PoolSlotCounts,
    ) {
        if !self.pod_cache.ready.is_ready() || obs_failed || outcome.reaped_unscheduled_slots > 0 {
            return;
        }
        let mut state = self.backoff_lock();
        if state.by_config.get(&config.id).is_some_and(|entry| {
            counts.ready >= i64::from(config.target_ready_slots)
                || outcome
                    .bound_warming_slots
                    .iter()
                    .any(|id| !entry.bound_baseline.contains(id))
        }) {
            state.by_config.remove(&config.id);
        }
    }

    fn allow_refill_after_unscheduled_reap(&self, config_id: Uuid, now: Instant) -> bool {
        self.backoff_lock()
            .by_config
            .get(&config_id)
            .is_none_or(|entry| entry.cooldown_until.is_none_or(|until| now >= until))
    }

    pub(super) fn note_warming_slots_created(&self, config_id: Uuid) {
        if let Some(entry) = self.backoff_lock().by_config.get_mut(&config_id) {
            entry.created_since_last_reap = true;
        }
    }

    fn unscheduled_reap_cooldown(&self, consecutive_reaps: u32) -> Option<Duration> {
        let base = self
            .unscheduled_warming_slot_timeout?
            .min(self.warming_slot_timeout);
        (consecutive_reaps > 1).then(|| {
            base.saturating_mul(1_u32 << (consecutive_reaps - 2).min(20))
                .min(self.warming_slot_timeout)
        })
    }

    #[cfg(test)]
    pub(super) async fn observe_warming_slots(
        &self,
        config: &PoolConfig,
        eviction_scope: NodeEvictionScope<'_>,
    ) -> Result<ReconcileSummary, WarmPoolError> {
        let mut outcome = ObserveWarmingOutcome::default();
        self.observe_warming_slots_into(config, eviction_scope, &mut outcome)
            .await?;
        Ok(outcome.summary)
    }

    pub(super) async fn observe_warming_slots_into(
        &self,
        config: &PoolConfig,
        eviction_scope: NodeEvictionScope<'_>,
        outcome: &mut ObserveWarmingOutcome,
    ) -> Result<(), WarmPoolError> {
        let content_hash = config.content_hash.to_string();

        if !self.pod_cache.ready.is_ready() {
            tracing::debug!(
                config_id = %config.id,
                "warm pool: skipping warming slot observation until pod reflector cache is ready"
            );
            return Ok(());
        }

        let warming_slots = self
            .timed_postgres("warming-slots", self.store.warming_slots(config.id))
            .await?;
        if warming_slots.is_empty() {
            return Ok(());
        }
        let warm_pods_by_name = cached_warm_pods_by_name(&self.pod_cache.store, config);
        for slot in &warming_slots {
            let pod = warm_pods_by_name.get(&slot.pod_name);
            if pod.is_some_and(|p| p.is_terminal() || p.is_deleting()) {
                continue;
            }
            let bound_node = slot
                .k8s_node_name
                .as_deref()
                .or_else(|| pod.and_then(|p| p.node_name()))
                .filter(|node| !node.is_empty());
            if let Some(node) = bound_node
                && eviction_scope.reason(node, &self.pod_config).is_none()
            {
                outcome.bound_warming_slots.insert(slot.id);
            }
        }

        let mut results = stream::iter(warming_slots)
            .map(|slot| {
                let pod = warm_pods_by_name.get(&slot.pod_name).cloned();
                let content_hash = content_hash.as_str();
                async move {
                    self.observe_warming_slot(
                        config,
                        content_hash,
                        eviction_scope,
                        slot,
                        pod.as_deref(),
                    )
                    .await
                }
            })
            .buffer_unordered(MAX_WARM_SLOT_OBSERVE_CONCURRENCY);

        let mut first_err: Option<WarmPoolError> = None;
        while let Some(result) = results.next().await {
            match result {
                Ok(slot_outcome) => {
                    outcome.summary += slot_outcome.summary;
                    outcome.reaped_unscheduled_slots +=
                        usize::from(slot_outcome.reaped_unscheduled);
                    if let Some(id) = slot_outcome.retired_bound_slot {
                        outcome.bound_warming_slots.remove(&id);
                    }
                }
                Err(err) => {
                    if err.is_shutdown() {
                        first_err = Some(WarmPoolError::Shutdown);
                    } else {
                        first_err.get_or_insert(err);
                    }
                }
            }
        }
        if let Some(err) = first_err {
            return Err(err);
        }

        Ok(())
    }

    async fn observe_warming_slot(
        &self,
        config: &PoolConfig,
        content_hash: &str,
        eviction_scope: NodeEvictionScope<'_>,
        slot: PoolSlot,
        pod: Option<&SandboxPodView>,
    ) -> Result<ObserveSingleWarmingSlot, WarmPoolError> {
        with_observe_permit_cancellable(&self.observe_permits, &self.shutdown_token, async {
            let mut outcome = ObserveSingleWarmingSlot::default();
            if self.shutdown_token.is_cancelled() {
                return Err(WarmPoolError::Shutdown);
            }
            let Some(pod) = pod else {
                // Keep full `warming_slot_timeout` for unobserved creates so pod-reflector
                // lag beyond short unscheduled timeouts never issues live `GET`s against `kube-apiserver`.
                if warming_slot_timed_out(slot.created_at, self.warming_slot_timeout)
                    && self.delete_slot_pod(&slot).await?
                {
                    outcome.summary.deleted_missing_pods += 1;
                }
                return Ok(outcome);
            };
            let bound_node = slot
                .k8s_node_name
                .as_deref()
                .or_else(|| pod.node_name())
                .filter(|node| !node.is_empty());
            if self.pod_config.node_services_ready_affinity
                && let Some(node) = bound_node
                && let Some(reason) = eviction_scope.reason(node, &self.pod_config)
            {
                if self.delete_slot_pod(&slot).await? {
                    record_unhealthy_slot_eviction(&mut outcome.summary, &slot, node, reason);
                }
                return Ok(outcome);
            }

            match claimable_slot_metadata(
                &slot,
                pod,
                &self.ready_probe,
                content_hash,
                &self.shutdown_token,
            )
            .await
            {
                ClaimableSlotMetadata::Cancelled => return Err(WarmPoolError::Shutdown),
                ClaimableSlotMetadata::Ready(metadata) => {
                    if let Some(reason) =
                        eviction_scope.reason(&metadata.node_name, &self.pod_config)
                    {
                        if self.delete_slot_pod(&slot).await? {
                            record_unhealthy_slot_eviction(
                                &mut outcome.summary,
                                &slot,
                                &metadata.node_name,
                                reason,
                            );
                            outcome.retired_bound_slot = Some(slot.id);
                        }
                        return Ok(outcome);
                    }
                    // Boxed: the update's future would otherwise be held
                    // inline in every slot observation's future.
                    let follows = Box::pin(
                        self.seeded_slot_follows_template_policy(config, &slot, pod, &metadata),
                    )
                    .await?;
                    if let Err(reason) = follows {
                        emit_promote_attempt(
                            content_hash,
                            PromoteOutcome::TemplatePolicyNotConfirmed,
                        );
                        tracing::info!(
                            config_id = %config.id,
                            content_hash = %content_hash,
                            slot = %slot.id,
                            pod = %slot.pod_name,
                            pod_ip = %metadata.pod_ip,
                            %reason,
                            "warm pool: slot promotion skipped because its template network policy wasn't confirmed"
                        );
                        return Box::pin(self.retire_unpromoted_warming_slot(slot, pod, outcome))
                            .await;
                    }
                    self.timed_postgres(
                        "mark-slot-ready",
                        self.store.mark_slot_ready(
                            slot.id,
                            &metadata.uid,
                            &metadata.pod_ip,
                            &metadata.node_name,
                        ),
                    )
                    .await?;
                    emit_promote_attempt(content_hash, PromoteOutcome::Promoted);
                    tracing::info!(
                        config_id = %config.id,
                        content_hash = %content_hash,
                        slot = %slot.id,
                        pod = %slot.pod_name,
                        pod_ip = %metadata.pod_ip,
                        "warm pool: slot promoted"
                    );
                    outcome.summary.marked_ready_slots += 1;
                    return Ok(outcome);
                }
                ClaimableSlotMetadata::PodNotReady => {
                    emit_promote_attempt(content_hash, PromoteOutcome::PodNotReady);
                    let ip = pod_ip_for_log(pod);
                    tracing::info!(config_id = %config.id, content_hash = %content_hash, slot = %slot.id, pod = %slot.pod_name, pod_ip = %ip, "warm pool: slot promotion skipped because pod is not ready");
                }
                ClaimableSlotMetadata::ProbeFailed(m) => {
                    emit_promote_attempt(content_hash, PromoteOutcome::ProbeFailed);
                    tracing::info!(config_id = %config.id, content_hash = %content_hash, slot = %slot.id, pod = %slot.pod_name, pod_ip = %m.pod_ip, "warm pool: slot promotion skipped because readiness probe failed");
                }
            }

            self.retire_unpromoted_warming_slot(slot, pod, outcome).await
        })
        .await
    }

    /// A warming slot that wasn't promoted this pass: its Pod is deleted
    /// once it's terminal or the slot has waited out its warming timeout,
    /// and the pass after that builds a replacement.
    async fn retire_unpromoted_warming_slot(
        &self,
        slot: PoolSlot,
        pod: &SandboxPodView,
        mut outcome: ObserveSingleWarmingSlot,
    ) -> Result<ObserveSingleWarmingSlot, WarmPoolError> {
        let (wt, ut) = (
            self.warming_slot_timeout,
            self.unscheduled_warming_slot_timeout,
        );
        let unsched = pod_is_unscheduled(pod) && !pod.is_terminal();
        let short_reap = ut.is_some() && pod_is_scheduler_unschedulable(pod);
        let deleted = if unsched {
            unscheduled_pod_timed_out(pod, &slot, effective_warming_slot_timeout(pod, wt, ut))
                && self.delete_unscheduled_warming_slot_pod(&slot, pod).await?
        } else {
            should_delete_unready_warming_pod(pod, &slot, wt) && self.delete_slot_pod(&slot).await?
        };
        if deleted {
            outcome.summary.deleted_unready_pods += 1;
            outcome.reaped_unscheduled |= short_reap;
            if !unsched {
                outcome.retired_bound_slot = Some(slot.id);
            }
        }
        Ok(outcome)
    }

    /// For a slot whose Pod was built with its template's policy as a seed
    /// (it carries the template reference), moves the slot onto its
    /// template's policy before the slot is promoted, from the policy and
    /// generation the template has now ([`super::probe::SbxManagerWarmSlotReadyProbe::follow_template_policy`]).
    /// The update carries the template's reference whatever the emission
    /// setting, which decides only whether a new slot is seeded. A slot built
    /// without one inherits from its first Create and sends nothing.
    /// `Err(reason)` leaves the slot unpromoted for this pass; only shutdown
    /// fails the observation.
    async fn seeded_slot_follows_template_policy(
        &self,
        config: &PoolConfig,
        slot: &PoolSlot,
        pod: &SandboxPodView,
        metadata: &crate::pod::ReadyPodMetadata,
    ) -> Result<Result<(), String>, WarmPoolError> {
        if pod
            .annotation(SandboxPodKey::ExpectedNetworkPolicyRef)
            .is_none()
        {
            return Ok(Ok(()));
        }
        let read = timed_io_cancellable(
            "warm-slot-template-network-policy",
            self.io_timeouts.postgres(),
            &self.shutdown_token,
            pplx_space_template_store::templates::present_network_policy(
                &self.pool,
                config.template_name.as_str(),
            ),
        )
        .await;
        let template_policy = match read {
            Ok(Some(present)) => present,
            Ok(None) => return Ok(Err("the template has no present row".to_string())),
            Err(TimedIoError::Shutdown) => return Err(WarmPoolError::Shutdown),
            Err(error) => return Ok(Err(error.to_string())),
        };
        let generation = u64::try_from(template_policy.network_policy_generation).unwrap_or(0);
        let template_default = (&template_policy.network_policy_json, generation);
        let network_policy = match slot_network_policy(
            pplx_space_policy_authority::GuardedClusterPolicyWrites::Emit,
            slot.reserved_sandbox_id,
            config.template_name.as_str(),
            Some(template_default),
        ) {
            Ok(network_policy) => network_policy,
            Err(missing) => return Ok(Err(missing.to_string())),
        };
        let update = timed_io_cancellable(
            "warm-slot-template-network-policy-update",
            WARM_SLOT_TEMPLATE_POLICY_TIMEOUT,
            &self.shutdown_token,
            self.ready_probe.follow_template_policy(
                slot,
                metadata,
                template_default,
                network_policy
                    .as_ref()
                    .map(|policy| &policy.expected_network_policy_ref),
            ),
        )
        .await;
        match update {
            Ok(()) => Ok(Ok(())),
            Err(TimedIoError::Shutdown) => Err(WarmPoolError::Shutdown),
            Err(error) => Ok(Err(error.to_string())),
        }
    }

    pub(super) async fn delete_unscheduled_warming_slot_pod(
        &self,
        slot: &PoolSlot,
        pod: &SandboxPodView,
    ) -> Result<bool, WarmPoolError> {
        let (Some(uid), Some(rv)) = (pod.uid(), pod.resource_version()) else {
            return Ok(false);
        };
        self.reap_unscheduled_pod(slot, uid, rv).await
    }

    async fn reap_unscheduled_pod(
        &self,
        slot: &PoolSlot,
        uid: &str,
        rv: &str,
    ) -> Result<bool, WarmPoolError> {
        if self.shutdown_token.is_cancelled() {
            return Err(WarmPoolError::Shutdown);
        }
        // Require `uid` + `resourceVersion` so a pod concurrently bound by `kube-scheduler` 409s.
        let conds = Preconditions {
            uid: Some(uid.into()),
            resource_version: Some(rv.into()),
        };
        let params = DeleteParams {
            preconditions: Some(conds),
            ..DeleteParams::default()
        };
        let pods: Api<Pod> = Api::namespaced(self.kube.clone(), &slot.pod_namespace);
        let fut = timed_io_uncancelled(
            "delete-unscheduled-warming-pod",
            self.io_timeouts.k8s(),
            pods.delete(&slot.pod_name, &params),
        );
        tokio::pin!(fut);
        let grace = self.post_sigterm_grace(FINALIZE_AFTER_K8S_MUTATION_TIMEOUT);
        let res = tokio::select! {
            biased;
            r = &mut fut => Some(r),
            () = self.shutdown_token.cancelled() => tokio::time::timeout(grace, &mut fut).await.ok(),
        };
        match res {
            Some(Ok(_)) => {}
            Some(Err(err)) if is_not_found_error(&err) => {}
            Some(Err(TimedIoError::Operation(KubeError::Api(r)))) if r.code == 409 => {
                return Ok(false);
            }
            Some(Err(err)) => return Err(err.into()),
            None => return Err(WarmPoolError::Shutdown),
        }
        self.timed_postgres_finalize(
            "delete-unscheduled-warming-slot-finalize",
            self.store.delete_open_slot(slot.id),
        )
        .await
    }

    pub(super) async fn record_surviving_unbound_warming_slots(
        &self,
        config: &PoolConfig,
        counts: PoolSlotCounts,
        placement: Option<Option<&NodeGroupPlacement>>,
        nh: &NodeHealthSnapshot,
    ) -> Result<bool, WarmPoolError> {
        if counts.warming <= 0 || !nh.tracks_slot_budget() {
            return Ok(true);
        }
        if !self.pod_cache.ready.is_ready() {
            nh.mark_pod_cache_cold();
            return Ok(true);
        }
        let slots = match self
            .timed_postgres("unbound-warming-slots", self.store.warming_slots(config.id))
            .await
        {
            Ok(slots) => slots,
            Err(err) if err.is_shutdown() => return Err(WarmPoolError::Shutdown),
            Err(error) => {
                tracing::warn!(
                    config_id = %config.id,
                    %error,
                    "warm pool: failed to query warming slots; charging open warming count conservatively"
                );
                let fallback = synthetic_unbound_warming_slots(config.id, counts.warming);
                nh.charge_unbound_warming_pods(&fallback, None);
                return Ok(false);
            }
        };
        let pods_by_name = cached_warm_pods_by_config_id(&self.pod_cache.store, config.id);
        let unbound = collect_unbound_warming_slots(slots, &pods_by_name, placement.is_none());
        nh.charge_unbound_warming_pods(&unbound, placement.flatten());
        Ok(true)
    }

    pub(super) async fn record_invalid_configs_unbound_warming_slots(
        &self,
        invalid_config_ids: &[Uuid],
        nh: &NodeHealthSnapshot,
    ) -> Result<(), WarmPoolError> {
        if invalid_config_ids.is_empty()
            || !nh.tracks_slot_budget()
            || nh.is_budget_incomplete()
            || nh.is_pod_cache_cold()
        {
            return Ok(());
        }
        if !self.pod_cache.ready.is_ready() {
            nh.mark_pod_cache_cold();
            return Ok(());
        }
        let conc = reconcile_config_concurrency(self.max_concurrent_configs);
        let outcomes = stream::iter(invalid_config_ids.iter().copied())
            .map(|config_id| async move {
                if nh.is_budget_incomplete() {
                    return Ok(());
                }
                match self
                    .timed_postgres("unbound-warming-slots", self.store.warming_slots(config_id))
                    .await
                {
                    Ok(slots) => {
                        let pods = cached_warm_pods_by_config_id(&self.pod_cache.store, config_id);
                        let unbound = collect_unbound_warming_slots(slots, &pods, true);
                        nh.charge_unbound_warming_pods(&unbound, None);
                        Ok(())
                    }
                    Err(err) if err.is_shutdown() => Err(WarmPoolError::Shutdown),
                    Err(_) => self.charge_failed_config_slot_counts(config_id, nh).await,
                }
            })
            .buffer_unordered(conc)
            .collect::<Vec<_>>()
            .await;
        outcomes.into_iter().collect::<Result<Vec<()>, _>>()?;
        Ok(())
    }

    async fn charge_failed_config_slot_counts(
        &self,
        config_id: Uuid,
        nh: &NodeHealthSnapshot,
    ) -> Result<(), WarmPoolError> {
        match self
            .timed_postgres(
                "failed-config-slot-counts",
                self.store.slot_counts(config_id),
            )
            .await
        {
            Ok(counts) => {
                let fallback = synthetic_unbound_warming_slots(config_id, counts.warming);
                nh.charge_unbound_warming_pods(&fallback, None);
                Ok(())
            }
            Err(err) if err.is_shutdown() => Err(WarmPoolError::Shutdown),
            Err(error) => {
                tracing::warn!(
                    config_id = %config_id,
                    %error,
                    "warm pool: failed to read warming slot counts for failed config; deferring pass refills"
                );
                nh.mark_budget_incomplete();
                Ok(())
            }
        }
    }

    pub(super) async fn observe_ready_slots(
        &self,
        config: &PoolConfig,
    ) -> Result<ReconcileSummary, WarmPoolError> {
        let mut summary = ReconcileSummary::default();
        if !self.pod_cache.ready.is_ready() {
            tracing::debug!(
                config_id = %config.id,
                "warm pool: skipping ready slot validation until pod reflector cache is ready"
            );
            return Ok(summary);
        }

        let ready_slots: Vec<_> = self
            .timed_postgres("ready-open-slots", self.store.open_slots(config.id))
            .await?
            .into_iter()
            .filter(|slot| slot.state == PoolSlotState::Ready)
            .collect();
        if ready_slots.is_empty() {
            return Ok(summary);
        }
        let warm_pods_by_name = cached_warm_pods_by_name(&self.pod_cache.store, config);

        for slot in ready_slots {
            if self.shutdown_token.is_cancelled() {
                return Err(WarmPoolError::Shutdown);
            }
            let Some(pod) = warm_pods_by_name.get(&slot.pod_name) else {
                if self.delete_slot_pod(&slot).await? {
                    summary.deleted_missing_pods += 1;
                }
                continue;
            };

            if ready_slot_matches_pod(&slot, pod) {
                continue;
            }

            if self.delete_slot_pod(&slot).await? {
                summary.deleted_unready_pods += 1;
            }
        }

        Ok(summary)
    }

    /// Subtract remaining worker `network-slots` headroom across configs in
    /// `config_reconcile_cursor` rotated order and create admitted pods concurrently.
    pub(super) async fn finalize_pass_creates(
        &self,
        results: &mut [ConfigReconcileResult],
        nh: &NodeHealthSnapshot,
    ) -> Result<usize, WarmPoolError> {
        let deferred_configs = results
            .iter()
            .filter(|entry| entry.deferred.is_some())
            .count();
        if deferred_configs == 0 {
            return Ok(0);
        }
        if !self.pod_cache.ready.is_ready() || nh.is_pod_cache_cold() {
            tracing::debug!(
                deferred_configs,
                "warm pool: skipping deferred pass refills until pod cache is ready"
            );
            for entry in results.iter_mut() {
                emit_settled_deferred_gauges(entry);
            }
            return Ok(deferred_configs);
        }
        let conc = reconcile_config_concurrency(self.max_concurrent_configs);
        if nh.tracks_slot_budget() && !nh.is_budget_incomplete() {
            let failed_ids: Vec<Uuid> = results
                .iter()
                .filter(|entry| entry.result.is_err())
                .map(|entry| entry.config.id)
                .collect();
            let outcomes = stream::iter(failed_ids)
                .map(|id| async move {
                    if nh.is_budget_incomplete() {
                        return Ok(());
                    }
                    self.charge_failed_config_slot_counts(id, nh).await
                })
                .buffer_unordered(conc)
                .collect::<Vec<_>>()
                .await;
            outcomes.into_iter().collect::<Result<Vec<()>, _>>()?;
        }
        if nh.is_budget_incomplete() {
            tracing::warn!(
                deferred_configs,
                "warm pool: skipping deferred pass refills because worker slot budget is incomplete"
            );
            for entry in results.iter_mut() {
                if entry.deferred.is_some()
                    && let Ok(summary) = &mut entry.result
                {
                    summary.failed_required_operations += 1;
                }
                emit_settled_deferred_gauges(entry);
            }
            return Ok(deferred_configs);
        }
        let env_targets: Vec<(usize, PoolConfig, bool)> = results
            .iter()
            .enumerate()
            .filter_map(|(idx, entry)| {
                let d = entry.deferred.as_ref()?;
                Some((idx, entry.config.clone(), d.environment_read_warned))
            })
            .collect();
        let env_reads = stream::iter(env_targets)
            .map(|(idx, cfg, warned)| async move {
                let res = catch_config_future(async {
                    let Some(env) = self.resolve_refill_environment(&cfg, warned).await? else {
                        return Ok(None);
                    };
                    let forward_rules = self.refill_egress_forward_rules(&cfg, warned).await?;
                    Ok(forward_rules.map(|forward_rules| (env, forward_rules)))
                })
                .await;
                (idx, res)
            })
            .buffered(conc)
            .collect::<Vec<_>>()
            .await;
        if self.shutdown_token.is_cancelled()
            || env_reads
                .iter()
                .any(|(_, res)| res.as_ref().is_err_and(WarmPoolError::is_shutdown))
        {
            return Err(WarmPoolError::Shutdown);
        }
        let pods: Api<Pod> = Api::namespaced(self.kube.clone(), &self.namespace);
        let mut admitted = Vec::new();
        for (idx, env_result) in env_reads {
            let resolved_env = match env_result {
                Ok(env) => env,
                Err(err) => {
                    if let Some(entry) = results.get_mut(idx) {
                        entry.result = Err(err);
                        entry.deferred = None;
                    }
                    continue;
                }
            };
            let Some((env, egress_forward_rules)) = resolved_env else {
                if let Some(entry) = results.get_mut(idx)
                    && let Ok(summary) = &mut entry.result
                {
                    summary.failed_required_operations += 1;
                }
                continue;
            };
            let Some(entry) = results.get(idx) else {
                continue;
            };
            let Some(d) = entry.deferred.as_ref() else {
                continue;
            };
            let pl = d.placement.as_ref();
            let req = env.filter(|e| e.required).map(|e| e.reference);
            let now = d.override_now.unwrap_or_else(Instant::now);
            if !self.allow_refill_after_unscheduled_reap(entry.config.id, now) {
                continue;
            }
            let (granted, avail) = nh.reserve_slot_budget(
                d.desired_creates,
                &self.pod_config,
                pl,
                req.as_ref(),
                egress_forward_rules,
            );
            if granted < d.desired_creates {
                tracing::info!(
                    config_id = %entry.config.id,
                    template = %entry.config.template_name,
                    desired_creates = d.desired_creates,
                    capped_creates = granted,
                    free_network_slots = avail.unwrap_or(0),
                    "warm pool: capping warming slot creation to remaining worker network-slots"
                );
            }
            admitted.push(AdmittedRefill {
                idx,
                config: entry.config.clone(),
                deferred: d.clone(),
                env,
                egress_forward_rules,
                creates: granted,
                retirements: 0,
            });
        }
        // Retirements take only the room left after every config's creates,
        // less the unbound Pods the budget doesn't charge, only while the
        // policy read here still has forward rules, and none while the
        // workers' free network slots are unknown.
        let mut held_back = None;
        for refill in &mut admitted {
            let retire = &refill.deferred.retire;
            if !refill.egress_forward_rules || retire.is_empty() {
                continue;
            }
            let held_back = *held_back.get_or_insert_with(|| nh.unbound_non_warm_pool_slots());
            let req = refill.env.filter(|e| e.required).map(|e| e.reference);
            refill.retirements = nh.reserve_retirement_budget(
                retire.len(),
                held_back,
                &self.pod_config,
                refill.deferred.placement.as_ref(),
                req.as_ref(),
            );
        }
        admitted.retain(|refill| refill.creates + refill.retirements > 0);
        let outcomes = stream::iter(admitted)
            .map(|refill| {
                let pods = &pods;
                async move {
                    let res = catch_config_future(self.execute_admitted_refill(
                        &refill.config,
                        &refill.deferred,
                        refill.env,
                        refill.egress_forward_rules,
                        refill.creates,
                        refill.retirements,
                        nh,
                        pods,
                    ))
                    .await;
                    (refill.idx, res)
                }
            })
            .buffer_unordered(conc)
            .collect::<Vec<_>>()
            .await;
        if self.shutdown_token.is_cancelled()
            || outcomes
                .iter()
                .any(|(_, res)| res.as_ref().is_err_and(WarmPoolError::is_shutdown))
        {
            return Err(WarmPoolError::Shutdown);
        }
        for (idx, outcome) in outcomes {
            match outcome {
                Ok(cs) => {
                    if let Some(entry) = results.get_mut(idx)
                        && let (Some(d), Ok(summary)) = (&mut entry.deferred, &mut entry.result)
                    {
                        match cs.reconciled_slot_counts {
                            Some(next) => d.counts_before_create = next,
                            None => summary.reconciled_slot_counts = None,
                        }
                        *summary += cs;
                    }
                }
                Err(err) => {
                    if let Some(entry) = results.get_mut(idx) {
                        entry.result = Err(err);
                        entry.deferred = None;
                    }
                }
            }
        }
        for entry in results.iter_mut() {
            emit_settled_deferred_gauges(entry);
        }
        Ok(0)
    }

    async fn resolve_refill_environment(
        &self,
        config: &PoolConfig,
        warned: bool,
    ) -> Result<Option<Option<PodEnvironment>>, WarmPoolError> {
        match self.pool_environment(config).await? {
            Ok(env) => Ok(Some(env)),
            Err(error) => {
                let (cid, rid) = (config.id, config.template_release_id);
                let msg = "warm pool: the template build's environment could not be read; not creating slots for this config this tick";
                if warned {
                    tracing::debug!(pool_config_id = %cid, template_release_id = %rid, %error, "{msg}");
                } else {
                    tracing::warn!(pool_config_id = %cid, template_release_id = %rid, %error, "{msg}");
                }
                Ok(None)
            }
        }
    }

    /// Whether the template's present policy has egress forward rules, so its
    /// warm Pods require the forward-rules node label and the slot budget
    /// counts only workers that publish it. A template without a present row
    /// reads as `false`. `Ok(None)` skips the config's refill this tick.
    async fn refill_egress_forward_rules(
        &self,
        config: &PoolConfig,
        warned: bool,
    ) -> Result<Option<bool>, WarmPoolError> {
        match self
            .read_egress_forward_rules("warm-pool-refill-template-network-policy", config)
            .await
        {
            Ok(forward_rules) => Ok(Some(forward_rules)),
            Err(TimedIoError::Shutdown) => Err(WarmPoolError::Shutdown),
            Err(error) => {
                let (cid, rid) = (config.id, config.template_release_id);
                let msg = "warm pool: the template's network policy could not be read; not creating slots for this config this tick";
                if warned {
                    tracing::debug!(pool_config_id = %cid, template_release_id = %rid, %error, "{msg}");
                } else {
                    tracing::warn!(pool_config_id = %cid, template_release_id = %rid, %error, "{msg}");
                }
                Ok(None)
            }
        }
    }

    /// The eviction stage's read of whether the template's present policy has
    /// egress forward rules. `Ok(None)` skips the config's unlabeled-node
    /// eviction this tick; NotReady eviction runs as for a policy without
    /// forward rules.
    pub(super) async fn eviction_egress_forward_rules(
        &self,
        config: &PoolConfig,
    ) -> Result<Option<bool>, WarmPoolError> {
        match self
            .read_egress_forward_rules("warm-pool-eviction-template-network-policy", config)
            .await
        {
            Ok(forward_rules) => Ok(Some(forward_rules)),
            Err(TimedIoError::Shutdown) => Err(WarmPoolError::Shutdown),
            Err(error) => {
                tracing::warn!(
                    pool_config_id = %config.id,
                    template_release_id = %config.template_release_id,
                    %error,
                    "warm pool: the template's network policy could not be read; skipping \
                     unlabeled-node slot eviction for this config this tick"
                );
                Ok(None)
            }
        }
    }

    /// Whether the template's present policy has egress forward rules; a
    /// template without a present row reads as `false`.
    async fn read_egress_forward_rules(
        &self,
        operation: &'static str,
        config: &PoolConfig,
    ) -> Result<bool, TimedIoError<pplx_space_postgres_pool::DbError>> {
        timed_io_cancellable(
            operation,
            self.io_timeouts.postgres(),
            &self.shutdown_token,
            pplx_space_template_store::templates::present_network_policy(
                &self.pool,
                config.template_name.as_str(),
            ),
        )
        .await
        .map(|present| {
            present.is_some_and(|present| present.network_policy_json.has_egress_forward_rules())
        })
    }

    /// Retires up to `retirements` of `d.retire`, then creates `creates`
    /// warming slots plus one for each slot the retirement fenced. A slot
    /// that is no longer open fences nothing and gets no replacement. A
    /// retirement that fails stops the retirements; a slot it fenced is left
    /// for the next pass's refill to replace. The summary's slot counts are
    /// `d.counts_before_create` after the retirements and creates; after a
    /// failed retirement they are read again from the store, and are `None`
    /// when that read fails.
    #[allow(
        clippy::too_many_arguments,
        reason = "the admitted refill's config, environment, forward-rules flag and budgets"
    )]
    pub(super) async fn execute_admitted_refill(
        &self,
        config: &PoolConfig,
        d: &DeferredConfigRefill,
        env: Option<PodEnvironment>,
        egress_forward_rules: bool,
        creates: usize,
        retirements: usize,
        nh: &NodeHealthSnapshot,
        pods: &Api<Pod>,
    ) -> Result<ReconcileSummary, WarmPoolError> {
        if self.shutdown_token.is_cancelled() {
            return Err(WarmPoolError::Shutdown);
        }
        let mut summary = ReconcileSummary::default();
        let mut retired = Vec::new();
        let mut retirement_failed = false;
        for candidate in d.retire.iter().take(retirements) {
            match self.delete_slot_pod(&candidate.slot).await {
                Ok(true) => {
                    record_unhealthy_slot_eviction(
                        &mut summary,
                        &candidate.slot,
                        &candidate.node,
                        UnhealthyNodeReason::ForwardRulesLabelMissing,
                    );
                    retired.push(candidate.slot.state);
                }
                Ok(false) => {}
                Err(err) if err.is_shutdown() => return Err(WarmPoolError::Shutdown),
                Err(error) => {
                    tracing::warn!(
                        config_id = %config.id,
                        template = %config.template_name,
                        slot_id = %candidate.slot.id,
                        %error,
                        "warm pool: failed to retire slot on node without the forward-rules label"
                    );
                    summary.failed_required_operations += 1;
                    retirement_failed = true;
                    break;
                }
            }
        }
        let granted = creates + retired.len();
        let pl = d.placement.as_ref();
        let req = env.filter(|e| e.required).map(|e| e.reference);
        let eff =
            nh.effective_pool_pod_config(&self.pod_config, pl, req.as_ref(), egress_forward_rules);
        let conc = warm_slot_create_concurrency(config);
        let retained_warming_slot = AtomicBool::new(false);
        let results = create_warming_slots(granted, conc, || {
            self.create_warming_slot_with_retention(
                config,
                pods,
                &eff,
                pl,
                env,
                egress_forward_rules,
                Some(&retained_warming_slot),
            )
        })
        .await;
        if results
            .iter()
            .any(|r| r.as_ref().is_err_and(WarmPoolError::is_shutdown))
        {
            return Err(WarmPoolError::Shutdown);
        }
        let cs = create_warming_slot_result(config, results);
        if cs.created_slots > 0 || retained_warming_slot.load(Ordering::Relaxed) {
            self.note_warming_slots_created(config.id);
        }
        summary.reconciled_slot_counts = if retirement_failed {
            self.slot_counts_after_failed_retirement(config).await?
        } else {
            Some(counts_after_create(
                d.counts_before_create,
                &retired,
                cs.created_slots,
            ))
        };
        summary += cs;
        Ok(summary)
    }

    /// The config's slot counts read from the store after a retirement
    /// failed, when whether its fence committed isn't known; `None` when
    /// the read fails.
    async fn slot_counts_after_failed_retirement(
        &self,
        config: &PoolConfig,
    ) -> Result<Option<PoolSlotCounts>, WarmPoolError> {
        match self
            .timed_postgres("retirement-slot-counts", self.store.slot_counts(config.id))
            .await
        {
            Ok(counts) => Ok(Some(counts)),
            Err(err) if err.is_shutdown() => Err(WarmPoolError::Shutdown),
            Err(error) => {
                tracing::warn!(
                    config_id = %config.id,
                    template = %config.template_name,
                    %error,
                    "warm pool: failed to read slot counts after a failed retirement; reporting none"
                );
                Ok(None)
            }
        }
    }

    #[cfg(test)]
    pub(super) async fn create_warming_slot(
        &self,
        config: &PoolConfig,
        pods: &Api<Pod>,
        pod_config: &SandboxPodConfigValues,
        node_group_placement: Option<&NodeGroupPlacement>,
        environment: Option<PodEnvironment>,
    ) -> Result<Option<PoolSlot>, WarmPoolError> {
        self.create_warming_slot_with_retention(
            config,
            pods,
            pod_config,
            node_group_placement,
            environment,
            false,
            None,
        )
        .await
    }

    /// Inserts a warming slot and creates its Pod. `egress_forward_rules` is
    /// the forward-rules flag the refill was admitted with, which set the slot
    /// budget and `pod_config`; the slot is skipped when the template's policy
    /// read with the slot row disagrees with it.
    #[allow(
        clippy::too_many_arguments,
        reason = "the slot's config, Pod inputs, admitted forward-rules flag and retention flag"
    )]
    async fn create_warming_slot_with_retention(
        &self,
        config: &PoolConfig,
        pods: &Api<Pod>,
        pod_config: &SandboxPodConfigValues,
        node_group_placement: Option<&NodeGroupPlacement>,
        environment: Option<PodEnvironment>,
        egress_forward_rules: bool,
        retained_warming_slot: Option<&AtomicBool>,
    ) -> Result<Option<PoolSlot>, WarmPoolError> {
        with_create_permit_cancellable(&self.create_permits, &self.shutdown_token, async {
            if self.shutdown_token.is_cancelled() {
                return Err(WarmPoolError::Shutdown);
            }
            let reserved_sandbox_id = SandboxId::new();
            let pod_name = pool_pod_name(reserved_sandbox_id);
            let mut tx = self
                .timed_postgres("insert-warming-slot-begin", self.pool.begin())
                .await?;
            let slot = match timed_io_cancellable(
                "insert-warming-slot",
                self.io_timeouts.postgres(),
                &self.shutdown_token,
                WarmPoolStore::insert_warming_slot_tx(
                    &mut tx,
                    NewPoolSlot {
                        config_id: config.id,
                        template_release_id: config.template_release_id,
                        reserved_sandbox_id,
                        template_name: &config.template_name,
                        content_hash: config.content_hash,
                        vcpu: config.vcpu,
                        memory: config.memory,
                        pod_name: &pod_name,
                        pod_namespace: &self.namespace,
                    },
                ),
            )
            .await
            {
                Ok(slot) => slot,
                Err(TimedIoError::Operation(PoolError::WarmingSlotRefused { reason, .. })) => {
                    tracing::info!(
                        config_id = %config.id,
                        template_release_id = %config.template_release_id,
                        template = %config.template_name,
                        %reason,
                        "warm pool: skipping warming slot creation because pool config is no longer warmable"
                    );
                    return Ok(None);
                }
                Err(err) => return Err(err.into()),
            };
            // The template's policy, read with the slot row so the Pod is
            // built with the policy and generation the slot was inserted at.
            let template_policy = self
                .timed_postgres(
                    "warming-slot-template-network-policy",
                    pplx_space_template_store::templates::present_network_policy(
                        &mut tx,
                        config.template_name.as_str(),
                    ),
                )
                .await?;
            let policy_forward_rules = template_policy
                .as_ref()
                .is_some_and(|present| present.network_policy_json.has_egress_forward_rules());
            if policy_forward_rules != egress_forward_rules {
                // Dropping the transaction rolls the slot row back; the next
                // tick plans the refill with the template's current policy.
                tracing::info!(
                    config_id = %config.id,
                    template_release_id = %config.template_release_id,
                    template = %config.template_name,
                    admitted_forward_rules = egress_forward_rules,
                    policy_forward_rules,
                    "warm pool: skipping warming slot creation because the template's forward rules changed after the refill was planned"
                );
                return Ok(None);
            }
            let network_policy = match slot_network_policy(
                self.guarded_cluster_policy_writes,
                reserved_sandbox_id,
                config.template_name.as_str(),
                template_policy.as_ref().map(|present| {
                    (
                        &present.network_policy_json,
                        u64::try_from(present.network_policy_generation).unwrap_or(0),
                    )
                }),
            ) {
                Ok(network_policy) => network_policy,
                Err(missing) => {
                    // Dropping the transaction rolls the slot row back.
                    tracing::info!(
                        config_id = %config.id,
                        template_release_id = %config.template_release_id,
                        template = %config.template_name,
                        reason = %missing,
                        "warm pool: skipping warming slot creation because its Pod can't carry the template's network policy"
                    );
                    return Ok(None);
                }
            };
            if self.shutdown_token.is_cancelled() {
                return Err(WarmPoolError::Shutdown);
            }
            let commit_res = self
                .timed_postgres_finalize("insert-warming-slot-commit", tx.commit())
                .await;
            match commit_res {
                Ok(()) if !self.shutdown_token.is_cancelled() => {}
                Err(err) if !self.shutdown_token.is_cancelled() => return Err(err),
                _ => {
                    if let Err(error) = self
                        .timed_postgres_finalize(
                            "create-warming-slot-pre-pod-shutdown-cleanup",
                            self.store.delete_open_slot(slot.id),
                        )
                        .await
                    {
                        tracing::warn!(slot_id = %slot.id, %error, "warm pool: failed to delete pre-pod warming slot on shutdown");
                    }
                    return Err(WarmPoolError::Shutdown);
                }
            }

            let pod = build_pool_pod(
                pod_config,
                &slot,
                node_group_placement,
                environment,
                network_policy.as_ref(),
            );
            let post_params = PostParams::default();
            let create_fut = timed_io_uncancelled(
                "create-warming-slot-pod",
                self.io_timeouts.k8s(),
                pods.create(&post_params, &pod),
            );
            tokio::pin!(create_fut);
            let post_sigterm_grace = self
                .io_timeouts
                .k8s()
                .min(self.post_sigterm_grace(Duration::from_millis(500)));
            let create_result = tokio::select! {
                biased;
                result = &mut create_fut => result,
                () = self.shutdown_token.cancelled() => {
                    match tokio::time::timeout(post_sigterm_grace, &mut create_fut).await {
                        Ok(result) => result,
                        Err(_) => Err(TimedIoError::Shutdown),
                    }
                }
            };
            match create_result {
                Ok(_) => Ok(Some(slot)),
                Err(TimedIoError::Shutdown) => {
                    // Fence and commit into unbound `claimed` before `DELETE /pods/<name>`
                    // so neither promotion nor claims can touch the slot if cleanup fails.
                    let fence = self.fence_open_slot_tx(slot.id);
                    match self.timed_postgres_finalize("fence-shutdown-warming-slot", fence).await {
                        Ok(true) => {}
                        Ok(false) => return Err(WarmPoolError::Shutdown),
                        Err(error) => {
                            tracing::warn!(slot_id = %slot.id, %error, "warm pool: failed to fence warming slot before shutdown cleanup");
                            return Err(WarmPoolError::Shutdown);
                        }
                    }
                    let k8s_budget = self
                        .io_timeouts
                        .k8s()
                        .min(self.post_sigterm_grace(FINALIZE_AFTER_K8S_MUTATION_TIMEOUT));
                    let reap = self.reap_fenced_tx(slot.id);
                    if timed_io_uncancelled(
                        "cleanup-shutdown-warming-pod",
                        k8s_budget,
                        pods.delete(&pod_name, &DeleteParams::default()),
                    )
                    .await
                    .map_or_else(|e| is_not_found_error(&e), |_| true)
                        && let Err(fence_err) = self
                            .timed_postgres_finalize("delete-shutdown-warming-slot", reap)
                            .await
                    {
                        tracing::warn!(
                            slot_id = %slot.id,
                            error = %fence_err,
                            "warm pool: failed to finalize warming slot after shutdown cleanup"
                        );
                    }
                    Err(WarmPoolError::Shutdown)
                }
                Err(err) => {
                    if should_cleanup_warming_slot_after_create_error(&err) {
                        if let Err(cleanup_err) = self
                            .timed_postgres_finalize(
                                "create-warming-slot-cleanup-row",
                                self.store.delete_open_slot(slot.id),
                            )
                            .await
                        {
                            if let Some(flag) = retained_warming_slot {
                                flag.store(true, Ordering::Relaxed);
                            }
                            return Err(cleanup_err);
                        }
                    } else if let Some(flag) = retained_warming_slot {
                        flag.store(true, Ordering::Relaxed);
                    }
                    Err(err.into())
                }
            }
        })
        .await
    }

    #[cfg(test)]
    pub(super) async fn reconcile_config(
        &self,
        config: &PoolConfig,
        nh: &NodeHealthSnapshot,
    ) -> Result<ReconcileSummary, WarmPoolError> {
        self.reconcile_config_with_clock(config, nh, None).await
    }

    #[cfg(test)]
    pub(super) async fn reconcile_config_at(
        &self,
        config: &PoolConfig,
        nh: &NodeHealthSnapshot,
        now: Instant,
    ) -> Result<ReconcileSummary, WarmPoolError> {
        self.reconcile_config_with_clock(config, nh, Some(now))
            .await
    }

    #[cfg(test)]
    async fn reconcile_config_with_clock(
        &self,
        config: &PoolConfig,
        nh: &NodeHealthSnapshot,
        now: Option<Instant>,
    ) -> Result<ReconcileSummary, WarmPoolError> {
        let (summary, deferred) = self.reconcile_config_deferred(config, nh, now).await?;
        let mut r = [ConfigReconcileResult {
            rotated_order: 0,
            config: config.clone(),
            result: Ok(summary),
            deferred,
        }];
        let deferred_refill_configs = self.finalize_pass_creates(&mut r, nh).await?;
        let [mut entry] = r;
        if let Ok(summary) = &mut entry.result {
            summary.deferred_refill_configs += deferred_refill_configs;
        }
        entry.result
    }
}

fn synthetic_unbound_warming_slots(config_id: Uuid, warming_count: i64) -> Vec<UnboundWarmingSlot> {
    let count = usize::try_from(warming_count).unwrap_or(0);
    (0..count)
        .map(|idx| UnboundWarmingSlot {
            pod_name: format!("fallback-warming-{config_id}-{idx}"),
            requested_slots: 1,
            required_environment: None,
            requires_node_services_ready: false,
            unscoped: true,
            requires_egress_forward_rules: false,
        })
        .collect()
}

fn collect_unbound_warming_slots(
    slots: Vec<PoolSlot>,
    pods_by_name: &HashMap<String, Arc<SandboxPodView>>,
    unscoped: bool,
) -> Vec<UnboundWarmingSlot> {
    slots
        .into_iter()
        .filter(|s| s.k8s_node_name.is_none())
        .filter_map(|slot| match pods_by_name.get(&slot.pod_name) {
            Some(p)
                if p.is_terminal()
                    || p.is_deleting()
                    || p.node_name().is_some_and(|n| !n.is_empty()) =>
            {
                None
            }
            Some(p) => {
                let req = p
                    .requires_environment_label()
                    .then(|| p.annotation(SandboxPodKey::Environment)?.parse().ok())
                    .flatten();
                Some(UnboundWarmingSlot {
                    pod_name: slot.pod_name,
                    requested_slots: p.network_slot_request().max(1),
                    required_environment: req,
                    requires_node_services_ready: p.requires_node_services_ready(),
                    unscoped,
                    requires_egress_forward_rules: p.requires_egress_forward_rules_label(),
                })
            }
            // Before the pod reflector observes the pod, its creation-time environment and
            // placement constraints aren't known; reserve conservatively across workers.
            None => Some(UnboundWarmingSlot {
                pod_name: slot.pod_name,
                requested_slots: 1,
                required_environment: None,
                requires_node_services_ready: false,
                unscoped: true,
                requires_egress_forward_rules: false,
            }),
        })
        .collect()
}

fn emit_settled_deferred_gauges(entry: &mut ConfigReconcileResult) {
    if entry.deferred.take().is_some()
        && let Ok(summary) = &entry.result
        && let Some(counts) = summary.reconciled_slot_counts
    {
        emit_slot_gauges(&entry.config, counts);
    }
}

async fn catch_config_future<T>(
    future: impl Future<Output = Result<T, WarmPoolError>>,
) -> Result<T, WarmPoolError> {
    match AssertUnwindSafe(future).catch_unwind().await {
        Ok(res) => res,
        Err(p) => Err(WarmPoolError::WorkerPanicked(panic_payload_message(&p))),
    }
}

fn pod_is_unscheduled(pod: &SandboxPodView) -> bool {
    pod.phase() == Some("Pending") && pod.node_name().is_none_or(str::is_empty)
}

pub(super) fn pod_is_scheduler_unschedulable(pod: &SandboxPodView) -> bool {
    pod_is_unscheduled(pod) && !pod.is_deleting() && pod.unschedulable_message().is_some()
}

pub(super) fn effective_warming_slot_timeout(
    pod: &SandboxPodView,
    warming_timeout: Duration,
    unscheduled_timeout: Option<Duration>,
) -> Duration {
    match unscheduled_timeout {
        Some(short) if pod_is_scheduler_unschedulable(pod) => short.min(warming_timeout),
        _ => warming_timeout,
    }
}

pub(super) fn unscheduled_pod_timed_out(
    pod: &SandboxPodView,
    slot: &PoolSlot,
    timeout: Duration,
) -> bool {
    if !warming_slot_timed_out(slot.created_at, timeout) {
        return false;
    }
    let Some(created) = pod.creation_timestamp() else {
        return true;
    };
    jiff::SignedDuration::try_from(timeout)
        .ok()
        .and_then(|d| created.checked_add(d).ok())
        .is_some_and(|deadline| deadline <= jiff::Timestamp::now())
}

pub(super) fn cached_warm_pods_by_name(
    pod_store: &Store<SandboxPodView>,
    config: &PoolConfig,
) -> HashMap<String, Arc<SandboxPodView>> {
    cached_warm_pods_by_config_id(pod_store, config.id)
}

fn cached_warm_pods_by_config_id(
    pod_store: &Store<SandboxPodView>,
    config_id: Uuid,
) -> HashMap<String, Arc<SandboxPodView>> {
    let config_id = config_id.to_string();
    pod_store
        .state()
        .into_iter()
        .filter(|pod| warm_pool_pod_matches_config(pod, &config_id))
        .filter(|pod| !pod.name().is_empty())
        .map(|pod| (pod.name().to_string(), pod))
        .collect()
}

fn warm_pool_pod_matches_config(pod: &SandboxPodView, config_id: &str) -> bool {
    pod.label(SandboxPodKey::PoolRole) == Some(SANDBOX_POOL_ROLE_WARM)
        && pod.label(SandboxPodKey::PoolConfigId) == Some(config_id)
}

fn create_warming_slot_result<T>(
    config: &PoolConfig,
    results: Vec<Result<Option<T>, WarmPoolError>>,
) -> ReconcileSummary {
    let mut summary = ReconcileSummary::default();
    for result in results {
        match result {
            Ok(Some(_)) => summary.created_slots += 1,
            Ok(None) => {}
            Err(err) => {
                summary.failed_required_operations += 1;
                tracing::warn!(
                    config_id = %config.id,
                    template_release_id = %config.template_release_id,
                    template = %config.template_name,
                    error = %err,
                    "warm pool: failed to create warming slot; continuing with remaining slots"
                );
            }
        }
    }
    summary
}

/// Run up to `create_count` warm-slot creations produced by `make`, keeping
/// at most `concurrency` in flight at a time, and return every result in
/// completion order. Errors are returned rather than short-circuited so the
/// caller can count successes and log failures without aborting the tick.
pub(super) async fn create_warming_slots<F, Fut, T>(
    create_count: usize,
    concurrency: usize,
    make: F,
) -> Vec<Result<T, WarmPoolError>>
where
    F: Fn() -> Fut,
    Fut: Future<Output = Result<T, WarmPoolError>>,
{
    stream::iter(0..create_count)
        .map(|_| make())
        .buffer_unordered(concurrency.max(1))
        .collect()
        .await
}

/// Clean up the `warming` row only on structured pre-commit `4xx` API rejections.
pub(super) fn should_cleanup_warming_slot_after_create_error(
    err: &TimedIoError<KubeError>,
) -> bool {
    matches!(
        err,
        TimedIoError::Operation(KubeError::Api(response))
            if (400..500).contains(&response.code)
                && !matches!(response.code, 408 | 409)
                && response.reason != "Failed to parse error data"
                && !matches!(response.reason.as_str(), "Timeout" | "ServerTimeout")
    )
}

#[cfg(test)]
mod slot_guard_tests;
