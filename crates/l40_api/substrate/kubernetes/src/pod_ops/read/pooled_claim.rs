//! Warm-pool claimed-pod observation with reflector-lag detection.

use super::*;
use pplx_space_substrate::PooledExecutionClaim;

#[derive(Debug)]
pub(crate) enum PooledClaimPodObservation {
    Observed(Option<Arc<SandboxPodView>>),
    ReflectorLagging,
}

pub(crate) fn pooled_claim_pod_reflector_lagging(
    claim: &PooledExecutionClaim,
    pod: &SandboxPodView,
) -> bool {
    let Some(expected_uid) = claim.pod_uid.as_ref().map(PodUid::as_str) else {
        return false;
    };
    // Warm-pool slots only reach `ready` after `mark_slot_ready` observed the
    // pod `Running` with `claim.pod_ip` under `expected_uid`, and a `Running`
    // pod never transitions back to `Pending` under the same UID. Any
    // non-deleting, non-terminal cached snapshot of `expected_uid` that isn't
    // usable yet (including an earlier `Pending` + `Unschedulable` scheduling
    // cycle before capacity freed up) is therefore pre-`Running` reflector lag.
    !pod.is_deleting()
        && matches!(pod.phase(), None | Some("Pending"))
        && pod.uid() == Some(expected_uid)
        && pod.pod_ip().is_none_or(|ip| ip == claim.pod_ip.as_str())
        && !pooled_claim_pod_is_usable(claim, Some(pod))
}

pub(crate) fn pooled_claim_pod_cache_is_authoritative(
    claim: &PooledExecutionClaim,
    pod: &SandboxPodView,
) -> bool {
    let Some(expected_uid) = claim.pod_uid.as_ref().map(PodUid::as_str) else {
        return false;
    };
    // `phase == "Unknown"` reflects node/kubelet communication uncertainty
    // rather than terminal pod failure, and a non-deleting `Running` snapshot
    // without a `pod_ip` is an unsettled status view; fall through to wait or
    // the bounded apiserver GET instead of invalidating a claimed warm-pool
    // slot from cache.
    pod.uid() == Some(expected_uid)
        && (pod.is_deleting()
            || terminal_pod_phase(pod).is_some()
            || (pod.phase() != Some("Unknown") && pod.pod_ip().is_some()))
        && !pooled_claim_pod_reflector_lagging(claim, pod)
}

impl KubernetesSubstrate {
    /// Observe an admitted warm-pool pod with reflector catch-up and a bounded
    /// apiserver `GET` verification fallback.
    ///
    /// Unlike a speculative multi-slot claim scan, an admitted lookup targets
    /// one already-reserved slot and cannot advance to another candidate
    /// without retiring it. After waiting up to `budgets.reflector_wait` for
    /// the reflector to catch up, a still-lagging pre-`Running` snapshot falls
    /// through to one bounded, coalesced apiserver `GET` so a wedged reflector
    /// does not spin on `Transient` until stale-claim reaping. If the
    /// apiserver also reports a pre-`Running` snapshot, returns
    /// [`PooledClaimPodObservation::ReflectorLagging`] so the caller retries
    /// without invalidating the slot.
    pub(crate) async fn read_pooled_claim_pod(
        &self,
        claim: &PooledExecutionClaim,
        error_context: &str,
    ) -> Result<PooledClaimPodObservation, SubstrateError> {
        let mut waited_for_reflector = false;
        match self
            .read_pooled_claim_pod_with_wait(
                claim,
                self.budgets.reflector_wait,
                &mut waited_for_reflector,
                error_context,
            )
            .await?
        {
            PooledClaimPodObservation::Observed(pod) => {
                Ok(PooledClaimPodObservation::Observed(pod))
            }
            PooledClaimPodObservation::ReflectorLagging => {
                crate::metrics::sandbox::api::read_sandbox_pod_outcome("get_fallback");
                let pod = self
                    .fetch_sandbox_pod_bounded(
                        &claim.pod_name,
                        claim.pod_uid.as_ref().map(PodUid::as_str),
                        CacheTrustPolicy::SettledOnly,
                        error_context,
                    )
                    .await?;
                if pod
                    .as_deref()
                    .is_some_and(|view| pooled_claim_pod_reflector_lagging(claim, view))
                {
                    return Ok(PooledClaimPodObservation::ReflectorLagging);
                }
                Ok(PooledClaimPodObservation::Observed(pod))
            }
        }
    }

    pub(crate) async fn read_pooled_claim_pod_with_wait(
        &self,
        claim: &PooledExecutionClaim,
        reflector_wait: Duration,
        waited_for_reflector: &mut bool,
        error_context: &str,
    ) -> Result<PooledClaimPodObservation, SubstrateError> {
        let authoritative_hit = || {
            self.lookup_cached_pod(
                &claim.pod_name,
                None,
                CacheTrustPolicy::SettledOrHealthyWatch,
            )
            .filter(|pod| pooled_claim_pod_cache_is_authoritative(claim, pod))
        };
        if let Some(pod) = authoritative_hit() {
            crate::metrics::sandbox::api::read_sandbox_pod_outcome("cache_settled");
            return Ok(PooledClaimPodObservation::Observed(Some(pod)));
        }
        if self.pod_reflector_watch_healthy() && !reflector_wait.is_zero() {
            *waited_for_reflector = true;
            if let Some(pod) = self
                .await_cached(&claim.pod_name, reflector_wait, authoritative_hit)
                .await
            {
                crate::metrics::sandbox::api::read_sandbox_pod_outcome("event_settled");
                return Ok(PooledClaimPodObservation::Observed(Some(pod)));
            }
        }
        if let Some(pod) = self.lookup_cached_pod(
            &claim.pod_name,
            None,
            CacheTrustPolicy::SettledOrHealthyWatch,
        ) {
            if pooled_claim_pod_cache_is_authoritative(claim, &pod) {
                crate::metrics::sandbox::api::read_sandbox_pod_outcome("event_settled");
                return Ok(PooledClaimPodObservation::Observed(Some(pod)));
            }
            if pooled_claim_pod_reflector_lagging(claim, &pod) {
                crate::metrics::sandbox::api::read_sandbox_pod_outcome("reflector_lagging");
                return Ok(PooledClaimPodObservation::ReflectorLagging);
            }
        }

        crate::metrics::sandbox::api::read_sandbox_pod_outcome("get_fallback");
        let pod = self
            .fetch_sandbox_pod_bounded(
                &claim.pod_name,
                claim.pod_uid.as_ref().map(PodUid::as_str),
                CacheTrustPolicy::SettledOnly,
                error_context,
            )
            .await?;
        Ok(PooledClaimPodObservation::Observed(pod))
    }
}
