//! Post-probe readiness confirmation and deferred pre-probe pod metadata persistence.

use std::sync::Arc;

use super::proxy_reresolve::{PostIpProxyState, is_transient_reresolve_error};
use super::store::{ActiveExecutionStatusRow, PlacementRetryDisposition};
use super::*;

/// Candidate pod metadata whose persistence is deferred until `probe_pod_proxy` succeeds.
#[derive(Debug, Clone)]
pub(crate) struct DeferredPodMetadata {
    pub(crate) pod: Arc<SandboxPodView>,
    pub(crate) pod_ip: PodIp,
    pub(crate) observed_row_uid: Option<String>,
    pub(crate) observed_row_updated_at: time::OffsetDateTime,
    pub(crate) observed_row_recovering: bool,
}

impl DeferredPodMetadata {
    fn pod_fence(&self) -> ExpectedPodFence<'_> {
        ExpectedPodFence(
            self.observed_row_uid.as_deref(),
            Some(self.observed_row_updated_at),
        )
    }
}

/// Defer pre-probe metadata writes when unpinned or when the active execution is `Recovering`.
pub(crate) fn should_defer_pre_probe_metadata(
    target: &PodProxyWaitTarget<'_>,
    is_recovering: bool,
) -> bool {
    target.pod_uid.is_none() || is_recovering
}

pub(super) fn is_live_execution_row(row: &ActiveExecutionStatusRow, generation: i64) -> bool {
    use pplx_space_sandbox_model::SandboxLifecycle as L;
    row.generation == generation
        && !is_suspended_lifecycle(&row.lifecycle)
        && !matches!(
            row.lifecycle.parse::<L>(),
            Ok(L::Deleting | L::Quarantined | L::Failed) | Err(_)
        )
        && !row.records_stopped_runtime_upgrade
        && !matches!(
            row.state,
            ActiveExecutionState::RecoveryFailed | ActiveExecutionState::Suspended
        )
}

pub(super) fn target_uid_matches_row(
    row: &ActiveExecutionStatusRow,
    target: &PodProxyWaitTarget<'_>,
) -> bool {
    let Some(expected_uid) = target.pod_uid else {
        return true;
    };
    let row_uid = row.pod_uid.as_ref().map(PodUid::as_str);
    row_uid == Some(expected_uid)
        || (row_uid.is_none() && row.state == ActiveExecutionState::Creating)
}

impl KubernetesSubstrate {
    /// Confirm `(sandbox_id, target.generation)` still owns the active execution after probing.
    pub(super) async fn record_confirmed(
        &self,
        sandbox_id: SandboxId,
        pod_ip: PodIp,
        source: PodIpSource,
        target: &PodProxyWaitTarget<'_>,
        state: &mut PostIpProxyState,
    ) -> Result<bool, SubstrateError> {
        match (source, target.pod_uid) {
            (PodIpSource::Published, _) => {
                self.confirm_published_ownership(sandbox_id, pod_ip, target, state)
                    .await
            }
            (PodIpSource::NodeReported, Some(pod_uid)) => {
                let recorded = self
                    .store
                    .record_confirmed_pod_ip(sandbox_id, target.generation, pod_uid, pod_ip)
                    .await?;
                if !recorded
                    && let Ok(row) = self.store.active_execution_status(sandbox_id).await
                    && !row.is_some_and(|r| {
                        is_live_execution_row(&r, target.generation)
                            && target_uid_matches_row(&r, target)
                    })
                {
                    state.mark_execution_retired();
                }
                Ok(recorded)
            }
            (PodIpSource::NodeReported, None) => Ok(false),
        }
    }

    async fn confirm_published_ownership(
        &self,
        sandbox_id: SandboxId,
        pod_ip: PodIp,
        target: &PodProxyWaitTarget<'_>,
        state: &mut PostIpProxyState,
    ) -> Result<bool, SubstrateError> {
        let row = match self.store.active_execution_status(sandbox_id).await {
            Ok(row) => row,
            Err(err) if is_transient_reresolve_error(&err) => return Ok(false),
            Err(err) => return Err(err),
        };
        let Some(row) = row.filter(|r| is_live_execution_row(r, target.generation)) else {
            state.mark_execution_retired();
            return Ok(false);
        };
        if !target_uid_matches_row(&row, target) {
            state.mark_execution_retired();
            return Ok(false);
        }

        let ip_str = pod_ip.to_string();
        let row_uid = row.pod_uid.as_ref().map(PodUid::as_str);
        if let Some(deferred) = state.take_deferred_for(pod_ip) {
            let pod_uid = deferred.pod.uid();
            if self
                .store
                .is_revoked_pod(sandbox_id, target.generation, pod_uid)
            {
                state.clear_candidate();
                return Ok(false);
            }
            let uid_compatible = row_uid == pod_uid
                || row_uid.is_none()
                || row_uid == deferred.observed_row_uid.as_deref();
            if !uid_compatible {
                state.clear_candidate();
                return Ok(false);
            }
            let allows_placement =
                crate::store::sandbox_allows_fenced_node_placement(&row.lifecycle);
            let node_name = assigned_pod_node_name(&deferred.pod).map(str::to_owned);
            let place_worker = allows_placement
                && node_name.is_some()
                && row.placed_worker_node().as_deref() != node_name.as_deref();
            let meta_matches = row_uid == pod_uid && row.pod_ip.as_deref() == Some(ip_str.as_str());
            if meta_matches && !place_worker {
                let mut confirmed_row = row;
                let pod_uid_owned = pod_uid.map(str::to_owned);
                if self
                    .maybe_repair_runtime_attribution(sandbox_id, &confirmed_row, &deferred.pod)
                    .await
                {
                    let Some(cur) = self
                        .recheck_published_confirmation(
                            sandbox_id,
                            target,
                            (pod_uid_owned.as_deref(), &ip_str),
                            deferred,
                            state,
                        )
                        .await?
                    else {
                        return Ok(false);
                    };
                    confirmed_row = cur;
                }
                state.apply_confirmed_row(
                    pod_uid_owned,
                    confirmed_row.placed_worker_node(),
                    Some(confirmed_row.updated_at),
                    crate::store::sandbox_allows_fenced_node_placement(&confirmed_row.lifecycle),
                );
                return Ok(true);
            }
            if row_uid != deferred.observed_row_uid.as_deref()
                || row.updated_at != deferred.observed_row_updated_at
            {
                state.clear_candidate();
                return Ok(false);
            }
            let pod_uid_owned = pod_uid.map(str::to_owned);
            let gf = (target.generation, deferred.pod_fence());
            let pi = (&*deferred.pod, Some(ip_str.as_str()));
            let pr = (place_worker, PlacementRetryDisposition::RetryConverges);
            match self
                .remember_fenced_pod_metadata(sandbox_id, gf, pi, pr)
                .await
            {
                Ok((Some((_, placed)), rejected)) => {
                    let Some(cur) = self
                        .recheck_published_confirmation(
                            sandbox_id,
                            target,
                            (pod_uid_owned.as_deref(), &ip_str),
                            deferred,
                            state,
                        )
                        .await?
                    else {
                        return Ok(false);
                    };
                    let placed_node = placed.and(node_name).or_else(|| cur.placed_worker_node());
                    state.apply_confirmed_row(
                        pod_uid_owned,
                        placed_node,
                        Some(cur.updated_at),
                        crate::store::sandbox_allows_fenced_node_placement(&cur.lifecycle)
                            && !rejected,
                    );
                    Ok(true)
                }
                Ok((None, _)) => {
                    state.clear_candidate();
                    Ok(false)
                }
                Err(err) if is_transient_reresolve_error(&err) => {
                    state.restore_deferred(deferred);
                    Ok(false)
                }
                Err(err) => Err(err),
            }
        } else {
            let ip_ok = row.pod_ip.as_deref() == Some(ip_str.as_str());
            let uid_ok = target.pod_uid.is_some()
                || state.tracked_uid().is_none_or(|tu| row_uid == Some(tu));
            let revoked = self
                .store
                .is_revoked_pod(sandbox_id, target.generation, row_uid);
            if !ip_ok || !uid_ok || revoked {
                state.clear_candidate();
                return Ok(false);
            }
            Ok(true)
        }
    }

    async fn maybe_repair_runtime_attribution(
        &self,
        sandbox_id: SandboxId,
        row: &ActiveExecutionStatusRow,
        pod: &SandboxPodView,
    ) -> bool {
        let pod_client = pod.client_id();
        if self.k8s.activation_client_attribution.is_enabled()
            && let Some(pod_uid) = pod.uid()
            && crate::store::attribution_update(
                &row.lifecycle,
                Some(pod_uid),
                Some(pod_uid),
                pod_client.as_ref(),
                row.activating_client_id.as_ref(),
            )
            .is_some()
        {
            if let Err(err) = self
                .store
                .repair_runtime_attribution(
                    sandbox_id,
                    row.generation,
                    pod_uid,
                    pod_client.as_ref(),
                )
                .await
            {
                tracing::warn!(
                    sandbox_id = %sandbox_id,
                    generation = row.generation,
                    error = %err,
                    "failed to repair the sandbox's activating client after readiness confirmation"
                );
            }
            return true;
        }
        false
    }

    async fn recheck_published_confirmation(
        &self,
        sandbox_id: SandboxId,
        target: &PodProxyWaitTarget<'_>,
        (pod_uid, ip_str): (Option<&str>, &str),
        deferred: DeferredPodMetadata,
        state: &mut PostIpProxyState,
    ) -> Result<Option<crate::store::ActiveExecutionStatusRow>, SubstrateError> {
        let reread = match self.store.active_execution_status(sandbox_id).await {
            Ok(r) => r,
            Err(err) if is_transient_reresolve_error(&err) => {
                state.restore_deferred(deferred);
                return Ok(None);
            }
            Err(err) => return Err(err),
        };
        let Some(cur) = reread.filter(|r| is_live_execution_row(r, target.generation)) else {
            state.mark_execution_retired();
            return Ok(None);
        };
        if !target_uid_matches_row(&cur, target)
            || cur.pod_uid.as_ref().map(PodUid::as_str) != pod_uid
            || cur.pod_ip.as_deref() != Some(ip_str)
            || self
                .store
                .is_revoked_pod(sandbox_id, target.generation, pod_uid)
        {
            state.clear_candidate();
            return Ok(None);
        }
        Ok(Some(cur))
    }
}
