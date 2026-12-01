//! Warm-slot creation and `warming` / `ready` pod observation.

use std::future::Future;

use futures_util::stream::{self, StreamExt};
use k8s_openapi::api::core::v1::Pod;
use kube::{
    Api, Error as KubeError,
    api::{DeleteParams, PostParams},
};
use pplx_space_cluster_pool::{NewPoolSlot, PoolConfig, PoolSlot, PoolSlotState, WarmPoolStore};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_pod::{NodeGroupPlacement, PodEnvironment, SandboxPodConfigValues};

use super::node_health::NodeEvictionScope;
use super::probe::{
    ClaimableSlotMetadata, claimable_slot_metadata, emit_promote_attempt, pod_ip_for_log,
    ready_slot_matches_pod,
};
use super::sweeps::record_unhealthy_slot_eviction;
use super::{
    FINALIZE_AFTER_K8S_MUTATION_TIMEOUT, MAX_WARM_SLOT_OBSERVE_CONCURRENCY, ReconcileSummary,
    Reconciler, TimedIoError, WarmPoolError, cached_warm_pods_by_name, is_not_found_error,
    should_delete_unready_warming_pod, timed_io_uncancelled, warming_slot_timed_out,
    with_create_permit_cancellable, with_observe_permit_cancellable,
};
use crate::metrics::warm_pool::PromoteOutcome;
use crate::pod::{build_pool_pod, pool_pod_name};

impl Reconciler {
    pub(super) async fn observe_warming_slots(
        &self,
        config: &PoolConfig,
        eviction_scope: NodeEvictionScope<'_>,
    ) -> Result<ReconcileSummary, WarmPoolError> {
        let mut summary = ReconcileSummary::default();
        let content_hash = config.content_hash.to_string();

        if !self.pod_cache.ready.is_ready() {
            tracing::debug!(
                config_id = %config.id,
                "warm pool: skipping warming slot observation until pod reflector cache is ready"
            );
            return Ok(summary);
        }

        let warming_slots = self
            .timed_postgres("warming-slots", self.store.warming_slots(config.id))
            .await?;
        if warming_slots.is_empty() {
            return Ok(summary);
        }
        let warm_pods_by_name = cached_warm_pods_by_name(&self.pod_cache.store, config);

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
                Ok(slot_summary) => summary += slot_summary,
                Err(err) => {
                    first_err.get_or_insert(err);
                }
            }
        }
        if let Some(err) = first_err {
            return Err(err);
        }

        Ok(summary)
    }

    async fn observe_warming_slot(
        &self,
        config: &PoolConfig,
        content_hash: &str,
        eviction_scope: NodeEvictionScope<'_>,
        slot: PoolSlot,
        pod: Option<&pplx_space_api::controllers::substrate::kubernetes::SandboxPodView>,
    ) -> Result<ReconcileSummary, WarmPoolError> {
        with_observe_permit_cancellable(&self.observe_permits, &self.shutdown_token, async {
            let mut summary = ReconcileSummary::default();
            if self.shutdown_token.is_cancelled() {
                return Err(WarmPoolError::Shutdown);
            }
            let Some(pod) = pod else {
                if warming_slot_timed_out(slot.created_at, self.warming_slot_timeout)
                    && self.delete_slot_pod(&slot).await?
                {
                    summary.deleted_missing_pods += 1;
                }
                return Ok(summary);
            };
            if self.pod_config.node_services_ready_affinity
                && let Some(node) = slot.k8s_node_name.as_deref().or_else(|| pod.node_name())
                && let Some(reason) = eviction_scope.reason(node, &self.pod_config)
            {
                if self.delete_slot_pod(&slot).await? {
                    record_unhealthy_slot_eviction(&mut summary, &slot, node, reason);
                }
                return Ok(summary);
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
                                &mut summary,
                                &slot,
                                &metadata.node_name,
                                reason,
                            );
                        }
                        return Ok(summary);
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
                    summary.marked_ready_slots += 1;
                    return Ok(summary);
                }
                ClaimableSlotMetadata::PodNotReady => {
                    emit_promote_attempt(content_hash, PromoteOutcome::PodNotReady);
                    tracing::info!(
                        config_id = %config.id,
                        content_hash = %content_hash,
                        slot = %slot.id,
                        pod = %slot.pod_name,
                        pod_ip = %pod_ip_for_log(pod),
                        "warm pool: slot promotion skipped because pod is not ready"
                    );
                }
                ClaimableSlotMetadata::ProbeFailed(metadata) => {
                    emit_promote_attempt(content_hash, PromoteOutcome::ProbeFailed);
                    tracing::info!(
                        config_id = %config.id,
                        content_hash = %content_hash,
                        slot = %slot.id,
                        pod = %slot.pod_name,
                        pod_ip = %metadata.pod_ip,
                        "warm pool: slot promotion skipped because readiness probe failed"
                    );
                }
            }

            if should_delete_unready_warming_pod(pod, &slot, self.warming_slot_timeout)
                && self.delete_slot_pod(&slot).await?
            {
                summary.deleted_unready_pods += 1;
            }

            Ok(summary)
        })
        .await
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

    pub(super) async fn create_warming_slot(
        &self,
        config: &PoolConfig,
        pods: &Api<Pod>,
        pod_config: &SandboxPodConfigValues,
        node_group_placement: Option<&NodeGroupPlacement>,
        environment: Option<PodEnvironment>,
    ) -> Result<PoolSlot, WarmPoolError> {
        with_create_permit_cancellable(&self.create_permits, &self.shutdown_token, async {
            if self.shutdown_token.is_cancelled() {
                return Err(WarmPoolError::Shutdown);
            }
            let reserved_sandbox_id = SandboxId::new();
            let pod_name = pool_pod_name(reserved_sandbox_id);
            let mut tx = self
                .timed_postgres("insert-warming-slot-begin", self.pool.begin())
                .await?;
            let slot = self
                .timed_postgres(
                    "insert-warming-slot",
                    WarmPoolStore::insert_warming_slot_tx(
                        &mut *tx,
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
                .await?;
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

            let pod = build_pool_pod(pod_config, &slot, node_group_placement, environment);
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
                .min(self.post_sigterm_grace(std::time::Duration::from_millis(500)));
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
                Ok(_) => Ok(slot),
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
                        self.timed_postgres_finalize(
                            "create-warming-slot-cleanup-row",
                            self.store.delete_open_slot(slot.id),
                        )
                        .await?;
                    }
                    Err(err.into())
                }
            }
        })
        .await
    }
}

pub(super) fn create_warming_slot_result<T>(
    config: &PoolConfig,
    results: Vec<Result<T, WarmPoolError>>,
) -> ReconcileSummary {
    let mut summary = ReconcileSummary::default();
    for result in results {
        match result {
            Ok(_) => summary.created_slots += 1,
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
