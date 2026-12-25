//! Stale-claim, receipt-backstop, cleanup-pending, unhealthy-node, and excess-slot sweeps.

use std::future::Future;
use std::time::{Duration, Instant};

use k8s_openapi::api::core::v1::Pod;
use kube::{
    Api,
    api::{DeleteParams, Preconditions},
};
use pplx_space_cluster_pool::{PoolConfig, PoolError, PoolSlot, WarmPoolStore};
use pplx_space_control_plane::controllers::substrate::SubstrateAdapter;
use pplx_space_sandbox_store::delete::delete_with_dependents;
use uuid::Uuid;

use super::node_health::{NodeEvictionScope, UnhealthyNodeReason};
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

    /// Up to `most` open slots of `config` on workers that have gone without
    /// the forward-rules label for [`FORWARD_RULES_LABEL_ABSENCE_WAIT`], for
    /// the refill to retire. Empty unless the scope allows the retirement, a
    /// worker has been without the label that long, and a ready worker in the
    /// config's scope publishes it. A warming slot's node is read from the pod
    /// cache.
    ///
    /// [`FORWARD_RULES_LABEL_ABSENCE_WAIT`]: super::node_health::FORWARD_RULES_LABEL_ABSENCE_WAIT
    pub(super) async fn unlabeled_retirement_candidates(
        &self,
        config: &PoolConfig,
        scope: NodeEvictionScope<'_>,
        most: usize,
    ) -> Result<Vec<RetirementCandidate>, WarmPoolError> {
        if most == 0
            || !scope.allow_unlabeled_retirement
            || !scope.node_health.has_unlabeled_retirement_candidates()
            || !scope.has_ready_labeled_worker()
        {
            return Ok(Vec::new());
        }
        let open_slots = self
            .timed_postgres(
                "unlabeled-node-open-slots",
                self.store.open_slots(config.id),
            )
            .await?;
        let warm_pods = cached_warm_pods_by_name(&self.pod_cache.store, config);
        Ok(open_slots
            .into_iter()
            .filter_map(|slot| {
                let cached_node = warm_pods
                    .get(&slot.pod_name)
                    .and_then(|pod| pod.node_name());
                let node = slot.k8s_node_name.as_deref().or(cached_node)?.to_owned();
                scope
                    .is_long_unlabeled(&node)
                    .then_some(RetirementCandidate { slot, node })
            })
            .take(most)
            .collect())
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

    pub(super) async fn delete_excess_open_slots(
        &self,
        config: &PoolConfig,
    ) -> Result<ReconcileSummary, WarmPoolError> {
        let target = target_open_slots(config);
        let open_slots = self
            .timed_postgres("excess-open-slots", self.store.open_slots(config.id))
            .await?;
        let delete_count = open_slots
            .len()
            .saturating_sub(usize::try_from(target).unwrap_or(0));
        let mut summary = ReconcileSummary::default();

        for slot in open_slots.into_iter().rev().take(delete_count) {
            if self.shutdown_token.is_cancelled() {
                return Err(WarmPoolError::Shutdown);
            }
            if self.delete_slot_pod(&slot).await? {
                summary.deleted_excess_slots += 1;
            }
        }

        Ok(summary)
    }

    pub(super) async fn delete_slot_pod(&self, slot: &PoolSlot) -> Result<bool, WarmPoolError> {
        if self.shutdown_token.is_cancelled() {
            return Err(WarmPoolError::Shutdown);
        }
        // Fence and commit into unbound `claimed` before `pods.delete` so no row
        // lock spans K8s I/O and finalization timeout cannot restore `ready`.
        if !self
            .timed_postgres("delete-slot-fence-open", self.fence_open_slot_tx(slot.id))
            .await?
        {
            return Ok(false);
        }

        let pods: Api<Pod> = Api::namespaced(self.kube.clone(), &slot.pod_namespace);
        let delete_params = DeleteParams::default();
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
            Some(Err(err)) => return Err(err.into()),
            None => return Err(WarmPoolError::Shutdown),
        }
        self.timed_postgres_finalize("delete-slot-finalize", self.reap_fenced_tx(slot.id))
            .await?;
        Ok(true)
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
                let delete_params = DeleteParams {
                    preconditions: expected_uid.map(|uid| Preconditions {
                        uid: Some(uid.to_owned()),
                        resource_version: None,
                    }),
                    ..DeleteParams::default()
                };
                match self
                    .timed_k8s(
                        "delete-claimed-slot-pod",
                        pods.delete(&slot.pod_name, &delete_params),
                    )
                    .await
                {
                    Ok(_) => Ok(()),
                    Err(err) if is_not_found_error(&err) => Ok(()),
                    Err(err) if expected_uid.is_some() && is_conflict_error(&err) => {
                        let live_pod = self
                            .timed_k8s(
                                "get-claimed-slot-pod-after-conflict",
                                pods.get_opt(&slot.pod_name),
                            )
                            .await?;
                        match live_pod {
                            None => Ok(()),
                            Some(pod) => {
                                let live_uid = pod
                                    .metadata
                                    .uid
                                    .as_deref()
                                    .map(str::trim)
                                    .filter(|u| !u.is_empty());
                                match live_uid {
                                    Some(uid) if Some(uid) != expected_uid => Ok(()),
                                    _ => Err(err.into()),
                                }
                            }
                        }
                    }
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

/// An open slot on a worker without the forward-rules label, and that
/// worker, picked by the config pass for the refill to retire.
#[derive(Debug, Clone)]
pub(super) struct RetirementCandidate {
    pub(super) slot: PoolSlot,
    pub(super) node: String,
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
        UnhealthyNodeReason::ForwardRulesLabelMissing => {
            summary.deleted_unlabeled_node_slots += 1;
            (
                "warm_pool_evict_forward_rules_label_missing",
                "warm pool: evicted unclaimed slot from node without the forward-rules label",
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
