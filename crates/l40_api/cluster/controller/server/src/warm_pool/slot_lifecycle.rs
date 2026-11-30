//! Warm-slot creation and `warming` / `ready` pod observation.

use std::future::Future;

use futures_util::stream::{self, StreamExt};
use k8s_openapi::api::core::v1::Pod;
use kube::{Api, Error as KubeError, api::PostParams};
use pplx_space_cluster_pool::{NewPoolSlot, PoolConfig, PoolSlot, PoolSlotState};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_pod::{NodeGroupPlacement, PodEnvironment};

use super::probe::{
    ClaimableSlotMetadata, claimable_slot_metadata, emit_promote_attempt, pod_ip_for_log,
    ready_slot_matches_pod,
};
use super::{
    ReconcileSummary, Reconciler, TimedIoError, WarmPoolError, cached_warm_pods_by_name,
    should_delete_unready_warming_pod, warming_slot_timed_out, with_create_permit,
};
use crate::metrics::warm_pool::PromoteOutcome;
use crate::pod::{build_pool_pod, pool_pod_name};

impl Reconciler {
    pub(super) async fn observe_warming_slots(
        &self,
        config: &PoolConfig,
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

        for slot in warming_slots {
            let Some(pod) = warm_pods_by_name.get(&slot.pod_name) else {
                if warming_slot_timed_out(slot.created_at, self.warming_slot_timeout)
                    && self.delete_slot_pod(&slot).await?
                {
                    summary.deleted_missing_pods += 1;
                }
                continue;
            };
            let pod = pod.as_ref();

            match claimable_slot_metadata(&slot, pod, &self.ready_probe, &content_hash).await {
                ClaimableSlotMetadata::Ready(metadata) => {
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
                    emit_promote_attempt(&content_hash, PromoteOutcome::Promoted);
                    tracing::info!(
                        config_id = %config.id,
                        content_hash = %content_hash,
                        slot = %slot.id,
                        pod = %slot.pod_name,
                        pod_ip = %metadata.pod_ip,
                        "warm pool: slot promoted"
                    );
                    summary.marked_ready_slots += 1;
                    continue;
                }
                ClaimableSlotMetadata::PodNotReady => {
                    emit_promote_attempt(&content_hash, PromoteOutcome::PodNotReady);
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
                    emit_promote_attempt(&content_hash, PromoteOutcome::ProbeFailed);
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
        }

        Ok(summary)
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
        node_group_placement: Option<&NodeGroupPlacement>,
        environment: Option<PodEnvironment>,
    ) -> Result<PoolSlot, WarmPoolError> {
        with_create_permit(&self.create_permits, async {
            let reserved_sandbox_id = SandboxId::new();
            let pod_name = pool_pod_name(reserved_sandbox_id);
            let slot = self
                .timed_postgres(
                    "insert-warming-slot",
                    self.store.insert_warming_slot(NewPoolSlot {
                        config_id: config.id,
                        template_release_id: config.template_release_id,
                        reserved_sandbox_id,
                        template_name: &config.template_name,
                        content_hash: config.content_hash,
                        vcpu: config.vcpu,
                        memory: config.memory,
                        pod_name: &pod_name,
                        pod_namespace: &self.namespace,
                    }),
                )
                .await?;

            let pod = build_pool_pod(&self.pod_config, &slot, node_group_placement, environment);
            if let Err(err) = self
                .timed_k8s(
                    "create-warming-slot-pod",
                    pods.create(&PostParams::default(), &pod),
                )
                .await
            {
                if should_cleanup_warming_slot_after_create_error(&err) {
                    self.timed_postgres(
                        "create-warming-slot-cleanup-row",
                        self.store.delete_open_slot(slot.id),
                    )
                    .await?;
                }
                return Err(err.into());
            }

            Ok(slot)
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

pub(super) fn should_cleanup_warming_slot_after_create_error(
    err: &TimedIoError<KubeError>,
) -> bool {
    !matches!(err, TimedIoError::Timeout(_))
}
