//! Stale-claim, receipt-backstop, cleanup-pending, unhealthy-node, and excess-slot sweeps.

use std::collections::HashSet;
use std::future::Future;
use std::time::{Duration, Instant};

use k8s_openapi::api::core::v1::Pod;
use kube::{
    Api,
    api::{DeleteParams, Preconditions},
};
use pplx_space_cluster_pool::{
    PoolConfig, PoolError, PoolSlot, PoolSlotCounts, PoolSlotState, WarmPoolStore,
};
use pplx_space_control_plane::controllers::substrate::{
    SubstrateAdapter, kubernetes::SandboxPodKey,
};
use pplx_space_sandbox_pod::NodeGroupPlacement;
use pplx_space_sandbox_store::delete::delete_with_dependents;
use uuid::Uuid;

use super::node_health::{NodeEvictionScope, NodeHealthSnapshot, UnhealthyNodeReason};
use super::{
    FINALIZE_AFTER_K8S_MUTATION_TIMEOUT, ReconcileSummary, Reconciler, WarmPoolError,
    cached_warm_pods_by_name, is_conflict_error, is_not_found_error, slot_matches_config,
    target_open_slots, timed_io_uncancelled,
};

const STALE_CLAIMED_SLOT_SWEEP_LIMIT: i64 = 100;
const CLEANUP_PENDING_SLOT_SWEEP_LIMIT: i64 = 100;
/// Generous relative to any in-flight sandbox-delete transaction: the sweep
/// only backstops receipts the delete paths' inline retire missed, so there
/// is no urgency, and staying far behind the deleting transaction removes any
/// chance of sampling its uncommitted absence.
const ORPHANED_RECEIPT_DRAIN_GRACE: Duration = Duration::from_secs(60 * 60);
/// The receipt backstops (dead-claimed and orphaned-bound sweeps) catch
/// receipts the inline retires in suspend finalization and sandbox delete
/// missed — steady-state matches are ~zero, so they run at a slow cadence
/// with a bounded scan window per run instead of rescanning the table every
/// reconcile tick. At 10k rows per 5 minutes a 700k-row table is fully
/// revisited in ~6 hours, which bounds how long a missed receipt can linger;
/// per-run Postgres cost stays constant as the table grows.
pub(super) const RECEIPT_BACKSTOP_INTERVAL: Duration = Duration::from_secs(5 * 60);
const RECEIPT_BACKSTOP_SCAN_WINDOW: i64 = 10_000;
/// Windows per backstop per gated run: 100k rows every 5 minutes sweeps a
/// 700k-row table in ~35 minutes while each individual query stays bounded
/// at [`RECEIPT_BACKSTOP_SCAN_WINDOW`] rows.
const RECEIPT_BACKSTOP_WINDOWS_PER_RUN: usize = 10;

#[derive(Default)]
pub(super) struct ReceiptBackstopState {
    pub(super) last_run: Option<Instant>,
    pub(super) dead_claimed_lap: Option<BackstopLap>,
    pub(super) orphaned_lap: Option<BackstopLap>,
}

/// One in-progress sweep lap: resume position plus the high-water id captured
/// when the lap started. Slot ids are UUIDv7, so pinning the lap to the ids
/// that existed at its start keeps lap length independent of the insert rate;
/// rows born mid-lap wait for the next lap. `None` in
/// [`ReceiptBackstopState`] means the next run starts a fresh lap.
#[derive(Clone, Copy)]
pub(super) struct BackstopLap {
    pub(super) cursor: Uuid,
    pub(super) high_water: Uuid,
}

#[derive(Clone, Copy)]
enum ReceiptBackstop {
    DeadClaimed,
    Orphaned,
}

impl Reconciler {
    pub(super) async fn delete_stale_claimed_slots(
        &self,
    ) -> Result<ReconcileSummary, WarmPoolError> {
        let slots = self
            .timed_postgres(
                "stale-unbound-claimed-slots",
                self.store.stale_unbound_claimed_slots(
                    self.claimed_slot_timeout,
                    STALE_CLAIMED_SLOT_SWEEP_LIMIT,
                ),
            )
            .await?;

        let summary = Self::delete_stale_claimed_slot_batch(slots, |slot| async move {
            self.delete_claimed_slot_pod(&slot).await
        })
        .await;
        if self.shutdown_token.is_cancelled() {
            return Err(WarmPoolError::Shutdown);
        }
        Ok(summary)
    }

    pub(super) async fn delete_stale_claimed_slot_batch<F, Fut>(
        slots: Vec<PoolSlot>,
        mut delete_slot: F,
    ) -> ReconcileSummary
    where
        F: FnMut(PoolSlot) -> Fut,
        Fut: Future<Output = Result<bool, WarmPoolError>>,
    {
        let mut summary = ReconcileSummary::default();

        for slot in slots {
            match delete_slot(slot.clone()).await {
                Ok(true) => summary.deleted_stale_claimed_slots += 1,
                Ok(false) => {}
                Err(err) if err.is_shutdown() => break,
                Err(err) => {
                    tracing::warn!(
                        pool_slot_id = %slot.id,
                        sandbox_id = %slot.reserved_sandbox_id,
                        pod_name = %slot.pod_name,
                        pod_namespace = %slot.pod_namespace,
                        error = %err,
                        "warm pool: failed to delete stale claimed slot; continuing reconcile"
                    );
                }
            }
        }

        summary
    }

    /// Run up to [`RECEIPT_BACKSTOP_WINDOWS_PER_RUN`] bounded windows of each
    /// receipt backstop, at most once per [`RECEIPT_BACKSTOP_INTERVAL`].
    /// Ticks inside the interval are no-ops. Each backstop commits its cursor
    /// after every successful window and the two run independently, so a
    /// failure in one neither rewinds its own completed windows nor the other
    /// backstop's progress.
    pub(super) async fn sweep_receipt_backstops(&self) -> Result<ReconcileSummary, WarmPoolError> {
        if self.shutdown_token.is_cancelled() {
            return Err(WarmPoolError::Shutdown);
        }
        {
            let mut state = self
                .receipt_backstops
                .lock()
                .expect("receipt backstop state mutex poisoned");
            if state
                .last_run
                .is_some_and(|at| at.elapsed() < RECEIPT_BACKSTOP_INTERVAL)
            {
                return Ok(ReconcileSummary::default());
            }
            state.last_run = Some(Instant::now());
        }

        let dead = self
            .run_backstop_lap_windows(ReceiptBackstop::DeadClaimed)
            .await;
        if dead.as_ref().is_err_and(WarmPoolError::is_shutdown) {
            return Err(WarmPoolError::Shutdown);
        }
        let orphaned = self
            .run_backstop_lap_windows(ReceiptBackstop::Orphaned)
            .await;
        if orphaned.as_ref().is_err_and(WarmPoolError::is_shutdown) {
            return Err(WarmPoolError::Shutdown);
        }

        let summary = ReconcileSummary {
            deleted_dead_claimed_slots: usize::try_from(*dead.as_ref().unwrap_or(&0))
                .expect("sweep bounded by scan window"),
            deleted_orphaned_receipts: usize::try_from(*orphaned.as_ref().unwrap_or(&0))
                .expect("sweep bounded by scan window"),
            ..Default::default()
        };
        dead?;
        orphaned?;
        Ok(summary)
    }

    /// Run one gated batch of windows for a single backstop, starting a fresh
    /// lap when none is in progress and committing the cursor to
    /// [`Reconciler::receipt_backstops`] after every window. Stops early when
    /// the lap completes; the next gated run starts the next lap.
    async fn run_backstop_lap_windows(
        &self,
        backstop: ReceiptBackstop,
    ) -> Result<u64, WarmPoolError> {
        let mut deleted = 0;
        for _ in 0..RECEIPT_BACKSTOP_WINDOWS_PER_RUN {
            if self.shutdown_token.is_cancelled() {
                return Err(WarmPoolError::Shutdown);
            }
            let lap = match self.backstop_lap(backstop) {
                Some(lap) => lap,
                None => {
                    let Some(high_water) = self
                        .timed_postgres("receipt-backstop-high-water", self.store.newest_slot_id())
                        .await?
                    else {
                        return Ok(deleted);
                    };
                    let lap = BackstopLap {
                        cursor: Uuid::nil(),
                        high_water,
                    };
                    self.store_backstop_lap(backstop, Some(lap));
                    lap
                }
            };

            let outcome = match backstop {
                ReceiptBackstop::DeadClaimed => {
                    self.timed_postgres(
                        "dead-claimed-slot-drain",
                        self.store.sweep_dead_claimed_slots_window(
                            self.claimed_slot_timeout,
                            lap.cursor,
                            lap.high_water,
                            RECEIPT_BACKSTOP_SCAN_WINDOW,
                        ),
                    )
                    .await?
                }
                ReceiptBackstop::Orphaned => {
                    self.timed_postgres(
                        "orphaned-receipt-drain",
                        self.store.sweep_orphaned_bound_receipts_window(
                            ORPHANED_RECEIPT_DRAIN_GRACE,
                            lap.cursor,
                            lap.high_water,
                            RECEIPT_BACKSTOP_SCAN_WINDOW,
                        ),
                    )
                    .await?
                }
            };
            deleted += outcome.deleted;
            match outcome.next_cursor {
                Some(cursor) => self.store_backstop_lap(
                    backstop,
                    Some(BackstopLap {
                        cursor,
                        high_water: lap.high_water,
                    }),
                ),
                None => {
                    self.store_backstop_lap(backstop, None);
                    return Ok(deleted);
                }
            }
        }
        Ok(deleted)
    }

    fn backstop_lap(&self, backstop: ReceiptBackstop) -> Option<BackstopLap> {
        let state = self
            .receipt_backstops
            .lock()
            .expect("receipt backstop state mutex poisoned");
        match backstop {
            ReceiptBackstop::DeadClaimed => state.dead_claimed_lap,
            ReceiptBackstop::Orphaned => state.orphaned_lap,
        }
    }

    fn store_backstop_lap(&self, backstop: ReceiptBackstop, lap: Option<BackstopLap>) {
        let mut state = self
            .receipt_backstops
            .lock()
            .expect("receipt backstop state mutex poisoned");
        match backstop {
            ReceiptBackstop::DeadClaimed => state.dead_claimed_lap = lap,
            ReceiptBackstop::Orphaned => state.orphaned_lap = lap,
        }
    }

    pub(super) async fn delete_cleanup_pending_slots(
        &self,
    ) -> Result<ReconcileSummary, WarmPoolError> {
        let slots = self
            .timed_postgres(
                "cleanup-pending-slots",
                self.store
                    .cleanup_pending_slots(CLEANUP_PENDING_SLOT_SWEEP_LIMIT),
            )
            .await?;

        let summary = Self::delete_cleanup_pending_slot_batch(slots, |slot| async move {
            self.delete_cleanup_pending_slot(&slot).await
        })
        .await;
        if self.shutdown_token.is_cancelled() {
            return Err(WarmPoolError::Shutdown);
        }
        Ok(summary)
    }

    pub(super) async fn delete_cleanup_pending_slot_batch<F, Fut>(
        slots: Vec<PoolSlot>,
        mut delete_slot: F,
    ) -> ReconcileSummary
    where
        F: FnMut(PoolSlot) -> Fut,
        Fut: Future<Output = Result<bool, WarmPoolError>>,
    {
        let mut summary = ReconcileSummary::default();

        for slot in slots {
            let result = delete_slot(slot.clone()).await;
            if result.as_ref().is_err_and(WarmPoolError::is_shutdown) {
                break;
            }
            Self::record_cleanup_pending_slot_delete_result(&mut summary, &slot, result);
        }

        summary
    }

    pub(super) fn record_cleanup_pending_slot_delete_result(
        summary: &mut ReconcileSummary,
        slot: &PoolSlot,
        result: Result<bool, WarmPoolError>,
    ) {
        match result {
            Ok(true) => {
                summary.deleted_cleanup_pending_slots += 1;
            }
            Ok(false) => {}
            Err(err) => {
                tracing::warn!(
                    pool_slot_id = %slot.id,
                    sandbox_id = %slot.reserved_sandbox_id,
                    pod_name = %slot.pod_name,
                    pod_namespace = %slot.pod_namespace,
                    error = %err,
                    "warm pool: failed to delete cleanup-pending slot; continuing reconcile"
                );
            }
        }
    }

    /// Evict unclaimed (`warming`/`ready`) slots on cordoned or unhealthy nodes before
    /// probing or refill. Inspects cached `pod.spec.node_name` for `warming` slots only
    /// when `node_services_ready_affinity` is enabled and the pod reflector is ready.
    pub(super) async fn evict_slots_on_unhealthy_nodes(
        &self,
        config: &PoolConfig,
        eviction_scope: NodeEvictionScope<'_>,
    ) -> Result<ReconcileSummary, WarmPoolError> {
        let mut summary = ReconcileSummary::default();
        if !eviction_scope.has_evictable_nodes(&self.pod_config) {
            return Ok(summary);
        }

        let open_slots = self
            .timed_postgres(
                "unhealthy-node-open-slots",
                self.store.open_slots(config.id),
            )
            .await?;
        if open_slots.is_empty() {
            return Ok(summary);
        }

        let warm_pods = (self.pod_config.node_services_ready_affinity
            && self.pod_cache.ready.is_ready())
        .then(|| cached_warm_pods_by_name(&self.pod_cache.store, config));

        for slot in open_slots {
            if self.shutdown_token.is_cancelled() {
                return Err(WarmPoolError::Shutdown);
            }
            let cached_node = warm_pods
                .as_ref()
                .and_then(|pods| pods.get(&slot.pod_name))
                .and_then(|pod| pod.node_name());
            let Some(node) = slot.k8s_node_name.as_deref().or(cached_node) else {
                continue;
            };
            let Some(reason) = eviction_scope.reason(node, &self.pod_config) else {
                continue;
            };
            if self.delete_slot_pod(&slot).await? {
                record_unhealthy_slot_eviction(&mut summary, &slot, node, reason);
            }
        }

        Ok(summary)
    }

    pub(super) async fn delete_mismatched_open_slots(
        &self,
        config: &PoolConfig,
    ) -> Result<ReconcileSummary, WarmPoolError> {
        let mut summary = ReconcileSummary::default();

        for slot in self
            .timed_postgres("mismatched-open-slots", self.store.open_slots(config.id))
            .await?
        {
            if self.shutdown_token.is_cancelled() {
                return Err(WarmPoolError::Shutdown);
            }
            if slot_matches_config(&slot, config, &self.namespace) {
                continue;
            }

            if self.delete_slot_pod(&slot).await? {
                summary.deleted_mismatched_slots += 1;
            }
        }

        Ok(summary)
    }

    /// Deletes open slots beyond the config's target: warming ones, then ready
    /// ones, newest first in each.
    ///
    /// A config with an open slot on a worker without the forward-rules label
    /// reads the template's policy, when it is over target or a worker in its
    /// placement has the label. When the policy has forward rules, the slots
    /// move to labeled workers: `moving` is set when a worker in the placement
    /// has the label, and [`next_move_delete`] picks the deletes. When the
    /// policy can't be read the sweep fails and deletes nothing, and when the
    /// placement isn't resolved `labeled` is `false`, so excess slots are still
    /// trimmed with UID-safe deletes while no new slots are built.
    pub(super) async fn delete_excess_open_slots(
        &self,
        config: &PoolConfig,
        placement: Option<Option<&NodeGroupPlacement>>,
        node_health: &NodeHealthSnapshot,
        moving: &mut bool,
    ) -> Result<ReconcileSummary, WarmPoolError> {
        let target = usize::try_from(target_open_slots(config)).unwrap_or(0);
        let open_slots = self
            .timed_postgres("excess-open-slots", self.store.open_slots(config.id))
            .await?;
        let delete_count = open_slots.len().saturating_sub(target);
        let labeled = placement.is_some_and(|pl| node_health.has_labeled_worker(pl));
        let mut fallback_slots = None;
        if target > 0 && (delete_count > 0 || labeled) {
            let slots = self.move_slots(config, open_slots.clone(), node_health);
            if slots.iter().any(|slot| slot.old) {
                let forward_rules = self.sweep_egress_forward_rules(config).await?;
                *moving = forward_rules && labeled;
                if forward_rules {
                    return self
                        .delete_excess_in_move(config, slots, target, labeled)
                        .await;
                }
            }
            fallback_slots = Some(slots);
        }
        let mut summary = ReconcileSummary::default();
        if delete_count == 0 {
            return Ok(summary);
        }
        let slots =
            fallback_slots.unwrap_or_else(|| self.move_slots(config, open_slots, node_health));
        let usable_count = slots
            .iter()
            .filter(|slot| slot.has_verified_identity())
            .count();
        let fallback_delete_count = usable_count.saturating_sub(target);
        if fallback_delete_count == 0 {
            return Ok(summary);
        }
        let min_ready_floor = (target > 0).then_some(target);

        for (slot, uid) in slots
            .into_iter()
            .rev()
            .filter(MoveSlot::has_verified_identity)
            .filter_map(|slot| slot.uid.map(|uid| (slot.slot, uid)))
            .take(fallback_delete_count)
        {
            if self.shutdown_token.is_cancelled() {
                return Err(WarmPoolError::Shutdown);
            }
            if self
                .delete_slot_pod_with_uid(&slot, Some(&uid), min_ready_floor)
                .await?
            {
                summary.deleted_excess_slots += 1;
            }
        }

        Ok(summary)
    }

    /// The open slots with where each stands in a move. A warming slot's node
    /// and UID are read from the Pod cache.
    fn move_slots(
        &self,
        config: &PoolConfig,
        open_slots: Vec<PoolSlot>,
        node_health: &NodeHealthSnapshot,
    ) -> Vec<MoveSlot> {
        let warm_pods = cached_warm_pods_by_name(&self.pod_cache.store, config);
        open_slots
            .into_iter()
            .map(|slot| {
                let slot_id = slot.id.to_string();
                let cached_pod = warm_pods.get(&slot.pod_name);
                let pod = cached_pod.filter(|pod| {
                    pod.annotation(SandboxPodKey::PoolSlotId) == Some(slot_id.as_str())
                });
                let slot_uid = slot
                    .pod_uid
                    .as_deref()
                    .map(str::trim)
                    .filter(|uid| !uid.is_empty());
                let pod_slot_id_mismatch = slot_uid.is_none()
                    && cached_pod.is_some_and(|cached| {
                        cached
                            .annotation(SandboxPodKey::PoolSlotId)
                            .is_some_and(|id| id != slot_id.as_str())
                    });
                let node = slot
                    .k8s_node_name
                    .as_deref()
                    .or_else(|| pod.and_then(|pod| pod.node_name()));
                let uid = slot_uid
                    .or_else(|| pod.and_then(|pod| pod.uid()))
                    .map(str::trim)
                    .filter(|uid| !uid.is_empty())
                    .map(str::to_owned);
                MoveSlot {
                    old: node.is_some_and(|node| node_health.is_unlabeled_worker(node)),
                    long_old: node.is_some_and(|node| node_health.is_long_unlabeled_worker(node)),
                    uid,
                    pod_slot_id_mismatch,
                    slot,
                }
            })
            .collect()
    }

    /// Deletes what [`next_move_delete`] picks. The policy is read again
    /// before each delete after the first, and the sweep stops when it no
    /// longer has forward rules.
    pub(super) async fn delete_excess_in_move(
        &self,
        config: &PoolConfig,
        mut slots: Vec<MoveSlot>,
        target: usize,
        labeled: bool,
    ) -> Result<ReconcileSummary, WarmPoolError> {
        let mut summary = ReconcileSummary::default();
        let mut policy_read = true;
        while let Some((idx, uid)) = next_move_delete(&slots, target, labeled) {
            if !std::mem::take(&mut policy_read) && !self.sweep_egress_forward_rules(config).await?
            {
                break;
            }
            // A slot the delete doesn't fence was claimed (or a concurrent
            // claim/lock left no spare ready slots above `target`).
            let slot = slots.remove(idx).slot;
            if self
                .delete_slot_pod_with_uid(&slot, Some(&uid), Some(target))
                .await?
            {
                summary.deleted_excess_slots += 1;
            }
        }
        Ok(summary)
    }

    /// The config's open slots after the sweep, counted from one read.
    pub(super) async fn open_slots_in_move(
        &self,
        config: &PoolConfig,
        node_health: &NodeHealthSnapshot,
    ) -> Result<OpenSlotsInMove, WarmPoolError> {
        let open_slots = self
            .timed_postgres("slot-counts", self.store.open_slots(config.id))
            .await?;
        let slots = self.move_slots(config, open_slots, node_health);
        let count = |of: &dyn Fn(&MoveSlot) -> bool| {
            i64::try_from(slots.iter().filter(|slot| of(slot)).count()).unwrap_or(i64::MAX)
        };
        Ok(OpenSlotsInMove {
            counts: PoolSlotCounts {
                warming: count(&|slot| !slot.is_ready()),
                ready: count(&MoveSlot::is_ready),
            },
            old_ready: count(&|slot| slot.old && slot.is_ready()),
            long_old: count(&|slot| slot.long_old),
            new_ids: slots
                .iter()
                .filter(|slot| !slot.old)
                .map(|slot| slot.slot.id)
                .collect(),
        })
    }

    /// Deletes an open slot and its Pod by name.
    pub(super) async fn delete_slot_pod(&self, slot: &PoolSlot) -> Result<bool, WarmPoolError> {
        Box::pin(self.delete_slot_pod_with_uid(slot, None, None)).await
    }

    /// Deletes an open slot and its Pod. With `uid`, the Pod is deleted only
    /// while it has that UID; a Pod of the same name with another UID stays,
    /// and the slot row is removed. With `min_ready_floor`, a `ready` slot is
    /// fenced only while at least that many other unlocked `ready` slots
    /// remain for the config.
    async fn delete_slot_pod_with_uid(
        &self,
        slot: &PoolSlot,
        uid: Option<&str>,
        min_ready_floor: Option<usize>,
    ) -> Result<bool, WarmPoolError> {
        if self.shutdown_token.is_cancelled() {
            return Err(WarmPoolError::Shutdown);
        }
        // Fence and commit into unbound `claimed` before `pods.delete` so no row
        // lock spans K8s I/O and finalization timeout cannot restore `ready`.
        if !self
            .timed_postgres(
                "delete-slot-fence-open",
                self.fence_open_slot_for_delete_tx(
                    slot.config_id,
                    slot.id,
                    uid.map(str::to_owned),
                    min_ready_floor,
                ),
            )
            .await?
        {
            return Ok(false);
        }

        let pods: Api<Pod> = Api::namespaced(self.kube.clone(), &slot.pod_namespace);
        let delete_params = delete_params_for_uid(uid);
        let delete_fut = timed_io_uncancelled(
            "delete-slot-pod",
            self.io_timeouts.k8s(),
            pods.delete(&slot.pod_name, &delete_params),
        );
        tokio::pin!(delete_fut);
        let grace = self.post_sigterm_grace(FINALIZE_AFTER_K8S_MUTATION_TIMEOUT);
        let delete_result = tokio::select! {
            biased;
            result = &mut delete_fut => Some(result),
            () = self.shutdown_token.cancelled() => {
                tokio::time::timeout(grace, &mut delete_fut)
                    .await
                    .ok()
            }
        };
        match delete_result {
            Some(Ok(_)) => {}
            Some(Err(err)) if is_not_found_error(&err) => {}
            Some(Err(err)) if is_conflict_error(&err) => match uid {
                Some(uid)
                    if self
                        .pod_with_uid_is_gone("get-slot-pod-after-conflict", &pods, slot, uid)
                        .await? => {}
                _ => return Err(err.into()),
            },
            Some(Err(err)) => return Err(err.into()),
            None => return Err(WarmPoolError::Shutdown),
        }
        self.timed_postgres_finalize("delete-slot-finalize", self.reap_fenced_tx(slot.id))
            .await?;
        Ok(true)
    }

    /// Whether the slot's Pod name now has no Pod or one with another UID.
    async fn pod_with_uid_is_gone(
        &self,
        operation: &'static str,
        pods: &Api<Pod>,
        slot: &PoolSlot,
        uid: &str,
    ) -> Result<bool, WarmPoolError> {
        let live_pod = self
            .timed_k8s(operation, pods.get_opt(&slot.pod_name))
            .await?;
        Ok(live_pod.is_none_or(|pod| {
            pod.metadata
                .uid
                .as_deref()
                .map(str::trim)
                .is_some_and(|live| !live.is_empty() && live != uid)
        }))
    }

    pub(super) async fn fence_open_slot_tx(&self, id: Uuid) -> Result<bool, PoolError> {
        Box::pin(async move {
            let mut tx = self.pool.begin().await?;
            let ok = WarmPoolStore::lock_open_slot_for_delete(&mut tx, id).await?
                && WarmPoolStore::fence_open_slot(&mut tx, id).await?;
            if ok {
                tx.commit().await?;
            }
            Ok(ok)
        })
        .await
    }

    pub(super) async fn fence_open_slot_for_delete_tx(
        &self,
        config_id: Uuid,
        id: Uuid,
        uid: Option<String>,
        min_ready_floor: Option<usize>,
    ) -> Result<bool, PoolError> {
        Box::pin(async move {
            let mut tx = self.pool.begin().await?;
            let Some(state) = WarmPoolStore::lock_open_slot_state_for_delete(&mut tx, id).await?
            else {
                return Ok(false);
            };
            if state == PoolSlotState::Ready
                && let Some(floor) = min_ready_floor
                && floor > 0
            {
                let floor = i64::try_from(floor).unwrap_or(i64::MAX);
                if !WarmPoolStore::has_at_least_other_ready_slots(&mut tx, config_id, id, floor)
                    .await?
                {
                    return Ok(false);
                }
            }
            let ok =
                WarmPoolStore::fence_open_slot_with_pod_uid(&mut tx, id, uid.as_deref()).await?;
            if ok {
                tx.commit().await?;
            }
            Ok(ok)
        })
        .await
    }

    pub(super) async fn reap_fenced_tx(&self, id: Uuid) -> Result<(), PoolError> {
        Box::pin(async move {
            let mut tx = self.pool.begin().await?;
            let z = Duration::ZERO;
            if WarmPoolStore::lock_stale_unbound_claimed_slot_for_delete(&mut tx, id, z).await? {
                WarmPoolStore::delete_locked_claimed_slot(&mut tx, id).await?;
                tx.commit().await?;
            }
            Ok(())
        })
        .await
    }

    /// Reap one stale unbound claimed slot: fence the slot row for deletion,
    /// delete the backing Kubernetes pod, then remove the slot row — in that
    /// order, with the pod delete outside any Postgres transaction. A slow
    /// Kubernetes API call must not pin a row lock and a pooled connection.
    ///
    /// Crash-safety comes from retry plus idempotence rather than atomicity:
    /// if anything fails after the pod delete, the slot row survives, the
    /// next sweep re-finds it, and the repeated pod delete lands on NotFound
    /// (tolerated). Committing `fence_stale_unbound` before `delete_pod`
    /// clears `claim_id` while keeping `state = 'claimed'`, so concurrent
    /// `bind_claimed_slot`, `release_claimed_slot`, and
    /// `release_lagging_claimed_slot` CAS writes can't adopt or return the
    /// slot while its pod is being torn down. The row is only removed after
    /// the locked re-verification inside `finalize_slot_delete` confirms the
    /// slot is still stale and unbound; a pre-stamp legacy bind uncommitted
    /// during the fence would fall back to repair loops.
    pub(super) async fn reap_stale_claimed_slot<RFut, PFut, FFut>(
        fence_stale_unbound: impl FnOnce() -> RFut,
        delete_pod: impl FnOnce() -> PFut,
        finalize_slot_delete: impl FnOnce() -> FFut,
    ) -> Result<bool, WarmPoolError>
    where
        RFut: Future<Output = Result<bool, WarmPoolError>>,
        PFut: Future<Output = Result<(), WarmPoolError>>,
        FFut: Future<Output = Result<bool, WarmPoolError>>,
    {
        // The batch scan that produced this candidate may be many seconds
        // stale by the time the slot is processed; fence right before the
        // irreversible pod delete.
        if !fence_stale_unbound().await? {
            return Ok(false);
        }
        delete_pod().await?;
        finalize_slot_delete().await
    }

    async fn delete_claimed_slot_pod(&self, slot: &PoolSlot) -> Result<bool, WarmPoolError> {
        Self::reap_stale_claimed_slot(
            || async {
                self.timed_postgres(
                    "delete-claimed-slot-recheck",
                    self.store.fence_stale_unbound_claimed_slot_for_delete(
                        slot.id,
                        self.claimed_slot_timeout,
                    ),
                )
                .await
            },
            || async {
                let pods: Api<Pod> = Api::namespaced(self.kube.clone(), &slot.pod_namespace);
                let expected_uid = slot
                    .pod_uid
                    .as_deref()
                    .map(str::trim)
                    .filter(|u| !u.is_empty());
                let delete_params = delete_params_for_uid(expected_uid);
                match self
                    .timed_k8s(
                        "delete-claimed-slot-pod",
                        pods.delete(&slot.pod_name, &delete_params),
                    )
                    .await
                {
                    Ok(_) => Ok(()),
                    Err(err) if is_not_found_error(&err) => Ok(()),
                    Err(err) if is_conflict_error(&err) => match expected_uid {
                        Some(uid)
                            if self
                                .pod_with_uid_is_gone(
                                    "get-claimed-slot-pod-after-conflict",
                                    &pods,
                                    slot,
                                    uid,
                                )
                                .await? =>
                        {
                            Ok(())
                        }
                        _ => Err(err.into()),
                    },
                    Err(err) => Err(err.into()),
                }
            },
            || async {
                self.timed_finalize_block("delete-claimed-slot-finalize", 4, async {
                    let mut tx = self.pool.begin().await.map_err(WarmPoolError::io)?;
                    if !WarmPoolStore::lock_stale_unbound_claimed_slot_for_delete(
                        &mut tx,
                        slot.id,
                        self.claimed_slot_timeout,
                    )
                    .await
                    .map_err(WarmPoolError::io)?
                    {
                        return Ok(false);
                    }
                    WarmPoolStore::delete_locked_claimed_slot(&mut tx, slot.id)
                        .await
                        .map_err(WarmPoolError::io)?;
                    tx.commit().await.map_err(WarmPoolError::io)?;
                    Ok(true)
                })
                .await
            },
        )
        .await
    }

    async fn delete_cleanup_pending_slot(&self, slot: &PoolSlot) -> Result<bool, WarmPoolError> {
        let sandbox_id = slot.reserved_sandbox_id;
        self.timed_grpc_substrate(
            "cleanup-pending-delete-execution",
            self.substrate.delete_execution(sandbox_id),
        )
        .await?;

        let deleted = self
            .timed_finalize_block("cleanup-pending-finalize", 5, async {
                let mut tx = self.pool.begin().await.map_err(WarmPoolError::io)?;
                if !WarmPoolStore::lock_cleanup_pending_slot_for_delete(&mut tx, slot.id)
                    .await
                    .map_err(WarmPoolError::io)?
                {
                    return Ok(false);
                }
                delete_with_dependents(&mut tx, slot.reserved_sandbox_id)
                    .await
                    .map_err(WarmPoolError::io)?;
                WarmPoolStore::delete_locked_cleanup_pending_slot(&mut tx, slot.id)
                    .await
                    .map_err(WarmPoolError::io)?;
                tx.commit().await.map_err(WarmPoolError::io)?;
                Ok(true)
            })
            .await?;
        if !deleted {
            return Ok(false);
        }

        tracing::info!(
            sandbox_id = %sandbox_id,
            pool_slot_id = %slot.id,
            pod_name = %slot.pod_name,
            pod_namespace = %slot.pod_namespace,
            "warm pool: deleted cleanup-pending claimed slot"
        );

        Ok(true)
    }
}

fn delete_params_for_uid(uid: Option<&str>) -> DeleteParams {
    DeleteParams {
        preconditions: uid.map(|uid| Preconditions {
            uid: Some(uid.to_owned()),
            resource_version: None,
        }),
        ..DeleteParams::default()
    }
}

/// Most slots a config holds beyond its target while its slots move to
/// workers with the forward-rules label.
const MAX_MOVE_EXTRA_SLOTS: usize = 2;

/// An open slot of a config whose slots may move.
#[derive(Debug, Clone)]
pub(super) struct MoveSlot {
    pub(super) slot: PoolSlot,
    /// On a worker without the forward-rules label.
    pub(super) old: bool,
    /// On a worker that has been without the label for the whole wait.
    pub(super) long_old: bool,
    /// The slot's Pod UID, from the row or the Pod cache.
    pub(super) uid: Option<String>,
    /// True when the row has no stored Pod UID and the cached Pod with the
    /// same name carries a different `PoolSlotId` annotation.
    pub(super) pod_slot_id_mismatch: bool,
}

impl MoveSlot {
    fn is_ready(&self) -> bool {
        self.slot.state == PoolSlotState::Ready
    }

    fn has_verified_identity(&self) -> bool {
        !self.pod_slot_id_mismatch && self.uid.is_some()
    }
}

/// A config's open slots while its slots move, from one read.
#[derive(Debug)]
pub(super) struct OpenSlotsInMove {
    pub(super) counts: PoolSlotCounts,
    /// Ready slots on workers without the label.
    pub(super) old_ready: i64,
    /// Slots on workers that have been without the label for the whole wait.
    long_old: i64,
    /// Open slots that aren't on a worker without the label.
    pub(super) new_ids: HashSet<Uuid>,
}

impl OpenSlotsInMove {
    /// The target the refill builds up to while the slots move.
    pub(super) fn raised_target(&self, target: i64) -> i64 {
        let most = i64::try_from(MAX_MOVE_EXTRA_SLOTS).unwrap_or(i64::MAX);
        target.saturating_add(self.long_old.min(most))
    }
}

/// The next slot the sweep deletes for a config with forward rules, and its
/// Pod's UID; `None` when the config holds no more than it may.
///
/// With a labeled worker the config may hold up to [`MAX_MOVE_EXTRA_SLOTS`]
/// slots beyond `target`, one for each pair of an old slot and a replacement
/// still warming. Old warming slots go first, then old ready ones, then other
/// warming ones and other ready ones, newest first in each. A ready slot goes
/// only while more than `target` are ready, and a slot whose Pod UID isn't
/// known is passed over. `slots` are in the order of
/// [`WarmPoolStore::open_slots`].
pub(super) fn next_move_delete(
    slots: &[MoveSlot],
    target: usize,
    labeled: bool,
) -> Option<(usize, String)> {
    let count = |of: &dyn Fn(&MoveSlot) -> bool| {
        slots
            .iter()
            .filter(|slot| slot.has_verified_identity() && of(slot))
            .count()
    };
    let usable_count = count(&|_| true);
    let extra = if labeled {
        MAX_MOVE_EXTRA_SLOTS
            .min(count(&|slot| slot.old))
            .min(count(&|slot| !slot.old && !slot.is_ready()))
    } else {
        0
    };
    if usable_count <= target.saturating_add(extra) {
        return None;
    }
    let spare_ready = count(&MoveSlot::is_ready) > target;
    [(true, false), (true, true), (false, false), (false, true)]
        .into_iter()
        .filter(|&(_, ready)| !ready || spare_ready)
        .find_map(|(old, ready)| {
            slots.iter().enumerate().rev().find_map(|(idx, slot)| {
                (slot.has_verified_identity() && slot.old == old && slot.is_ready() == ready)
                    .then(|| slot.uid.clone().map(|uid| (idx, uid)))
                    .flatten()
            })
        })
}

pub(super) fn record_unhealthy_slot_eviction(
    summary: &mut ReconcileSummary,
    slot: &PoolSlot,
    node: &str,
    reason: UnhealthyNodeReason,
) {
    let (log_reason, message) = match reason {
        UnhealthyNodeReason::Cordoned => {
            summary.deleted_cordoned_slots += 1;
            (
                "warm_pool_evict_cordoned",
                "warm pool: evicted unclaimed slot from cordoned node",
            )
        }
        UnhealthyNodeReason::NotReady => {
            summary.deleted_unhealthy_node_slots += 1;
            (
                "warm_pool_evict_unhealthy_node",
                "warm pool: evicted unclaimed slot from unhealthy node",
            )
        }
    };
    tracing::info!(
        slot_id = %slot.id,
        pod = %slot.pod_name,
        node = %node,
        slot_state = ?slot.state,
        reason = log_reason,
        "{message}"
    );
}
