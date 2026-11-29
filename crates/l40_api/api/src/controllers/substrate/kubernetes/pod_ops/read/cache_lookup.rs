//! Cached and bounded uncached pod reads for the Kubernetes substrate.

use super::*;

#[derive(Debug, Clone)]
pub(in crate::controllers::substrate::kubernetes) enum PooledClaimPodObservation {
    /// Authoritative cached or uncached view of the claimed pod (`None` when an
    /// uncached apiserver `GET` confirmed `404`).
    Observed(Option<Arc<SandboxPodView>>),
    /// A healthy reflector still holds a pre-`Running` snapshot of the claimed
    /// pod's UID after `reflector_wait`; the caller preserves the warm slot
    /// rather than retiring it or issuing an uncached `GET`.
    ReflectorLagging,
}

fn pooled_claim_pod_reflector_lagging(claim: &PooledExecutionClaim, pod: &SandboxPodView) -> bool {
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

fn pooled_claim_pod_cache_is_authoritative(
    claim: &PooledExecutionClaim,
    pod: &SandboxPodView,
) -> bool {
    let Some(expected_uid) = claim.pod_uid.as_ref().map(PodUid::as_str) else {
        return false;
    };
    // `phase == "Unknown"` reflects node/kubelet communication uncertainty
    // rather than terminal pod failure; fall through to the bounded apiserver
    // GET instead of invalidating a claimed warm-pool slot from cache.
    pod.uid() == Some(expected_uid)
        && (pod.is_deleting() || pod.phase() != Some("Unknown"))
        && !pooled_claim_pod_reflector_lagging(claim, pod)
}

impl KubernetesSubstrate {
    /// The cached view of `pod_name`, shared with the store rather than
    /// copied: the `Arc` is a refcount bump, not a deep clone.
    pub fn lookup_sandbox_pod(&self, pod_name: &str) -> Option<Arc<SandboxPodView>> {
        let key = ObjectRef::<SandboxPodView>::new(pod_name).within(&self.k8s.sandbox_namespace);
        self.pod_store.get(&key)
    }

    /// Read a sandbox pod directly from the apiserver, bypassing the
    /// reflector cache without applying `budgets.readiness_pod_get`. Callers
    /// that need bounded apiserver reads should wrap with an explicit deadline
    /// or use `fetch_sandbox_pod_bounded` (`kube_client::Config` disables
    /// `read_timeout` for watch streams).
    pub async fn read_sandbox_pod_uncached(
        &self,
        pod_name: &str,
    ) -> Result<Option<Arc<SandboxPodView>>, KubeError> {
        fetch_sandbox_pod_uncached(&self.k8s, pod_name).await
    }

    /// Like [`Self::read_sandbox_pod_uncached`], but in `namespace` rather than
    /// the configured sandbox namespace. For callers proving a pod absent from
    /// an execution row's recorded `pod_namespace`: reading a pod tracked in
    /// another namespace from the configured one would 404 and read as absent.
    pub async fn read_sandbox_pod_uncached_in_namespace(
        &self,
        namespace: &str,
        pod_name: &str,
    ) -> Result<Option<Arc<SandboxPodView>>, KubeError> {
        fetch_sandbox_pod_uncached_in(&self.k8s, namespace, pod_name).await
    }

    /// Reads a sandbox pod with cache-first, event-wait, kube-apiserver-
    /// fallback semantics.
    ///
    /// 1. **Authoritative cache hit** (settled pod, or `Pending` while the
    ///    sandbox-pod reflector has completed its initial sync and its watch
    ///    isn't failing or mid-re-list) → return cached immediately with no
    ///    wait and no apiserver `GET`.
    /// 2. **Cache miss on a healthy reflector** → wait up to
    ///    `SubstrateBudgets::reflector_wait` on the shared reflector event
    ///    stream, aborting early if the watch faults, and return cached as soon
    ///    as the entry becomes authoritative.
    /// 3. **Cache miss after the event budget** or **degraded/unready
    ///    reflector** → fall through to a single direct `GET /pods/{name}`
    ///    bounded by `SubstrateBudgets::readiness_pod_get` (surfacing a timeout
    ///    as `KubeError::Service`).
    ///
    /// A quiet watch stays healthy however long it delivers no events
    /// (`client_live_pods.rs`): kube's watcher reconnects on idle timeout, and
    /// `watch_failing` flips only on a watch error, stream end, or active
    /// re-list (`Init`..`InitDone`).
    pub async fn read_sandbox_pod(
        &self,
        pod_name: &str,
    ) -> Result<Option<Arc<SandboxPodView>>, KubeError> {
        if let Some(pod) = self
            .read_settled_sandbox_pod(pod_name, self.budgets.reflector_wait)
            .await
        {
            return Ok(Some(pod));
        }
        timeout(
            self.budgets.readiness_pod_get,
            fetch_sandbox_pod_uncached(&self.k8s, pod_name),
        )
        .await
        .map_err(|_| {
            tracing::warn!(
                pod_name,
                timeout_ms = self.budgets.readiness_pod_get.as_millis(),
                "bounded Kubernetes pod GET timed out; failing fast"
            );
            KubeError::Service(Box::new(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                format!(
                    "pod read timed out after {:?}",
                    self.budgets.readiness_pod_get
                ),
            )))
        })?
    }

    fn healthy_pod_watch_generation(&self) -> Option<u64> {
        self.pod_client_index
            .healthy_watch_generation(self.pod_reflector_ready.is_ready())
    }

    pub(in crate::controllers::substrate::kubernetes) fn pod_reflector_watch_healthy(
        &self,
    ) -> bool {
        self.healthy_pod_watch_generation().is_some()
    }

    /// Look up a cached pod under `policy`, validating the reflector watch
    /// generation before and after reading `pod_store` (`InitDone` swaps the
    /// store before advancing the healthy generation). If a re-list completed
    /// between the two samples, retries once against the newly installed store
    /// so the immediate healthy-cache path stays zero-wait.
    fn lookup_cached_pod(
        &self,
        pod_name: &str,
        expected_uid: Option<&str>,
        policy: CacheTrustPolicy,
    ) -> Option<Arc<SandboxPodView>> {
        if matches!(policy, CacheTrustPolicy::BypassCache) {
            return None;
        }
        for _ in 0..2 {
            let gen_before = self.healthy_pod_watch_generation();
            if matches!(policy, CacheTrustPolicy::HealthyWatchOnly) && gen_before.is_none() {
                return None;
            }
            let pod = self.lookup_sandbox_pod(pod_name);
            let gen_after = self.healthy_pod_watch_generation();
            if let Some(pod) = pod {
                if expected_uid.is_some_and(|expected| pod.uid() != Some(expected)) {
                    if gen_before == gen_after || gen_after.is_none() {
                        return None;
                    }
                    continue;
                }
                match policy {
                    CacheTrustPolicy::SettledOnly => {
                        if pod_status_is_monotonic(&pod)
                            || (gen_before.is_some()
                                && gen_before == gen_after
                                && pod_status_is_settled(&pod))
                        {
                            return Some(pod);
                        }
                        if gen_before == gen_after || gen_after.is_none() {
                            return None;
                        }
                    }
                    CacheTrustPolicy::SettledOrHealthyWatch => {
                        if pod_status_is_monotonic(&pod) {
                            return Some(pod);
                        }
                        if gen_before.is_some() && gen_before == gen_after {
                            return Some(pod);
                        }
                        if gen_before == gen_after || gen_after.is_none() {
                            return None;
                        }
                    }
                    CacheTrustPolicy::HealthyWatchOnly => {
                        if gen_before.is_some() && gen_before == gen_after {
                            return Some(pod);
                        }
                        gen_after?;
                    }
                    CacheTrustPolicy::BypassCache => unreachable!("handled before loop"),
                }
            } else if gen_before == gen_after || gen_after.is_none() {
                return None;
            }
        }
        None
    }

    /// Re-evaluates `probe` when the reflector signals `pod_name`, a nameless
    /// watch-state change, or `Lagged` until it yields, the watch turns
    /// unhealthy, or `wait` elapses; probes once more before giving up.
    pub(super) async fn await_cached<T>(
        &self,
        pod_name: &str,
        wait: Duration,
        mut probe: impl FnMut() -> Option<T>,
    ) -> Option<T> {
        let mut rx = self.pod_events.subscribe();
        let deadline = Instant::now() + wait;
        loop {
            if let Some(found) = probe() {
                return Some(found);
            }
            if !self.pod_reflector_watch_healthy() || Instant::now() >= deadline {
                break;
            }
            loop {
                match timeout_at(deadline, rx.recv()).await {
                    Ok(Ok(event_pod_name))
                        if !event_pod_name.is_empty() && event_pod_name != pod_name =>
                    {
                        if !self.pod_reflector_watch_healthy() || Instant::now() >= deadline {
                            return probe();
                        }
                    }
                    Ok(Ok(_)) | Ok(Err(tokio::sync::broadcast::error::RecvError::Lagged(_))) => {
                        break;
                    }
                    Ok(Err(tokio::sync::broadcast::error::RecvError::Closed)) | Err(_) => {
                        return probe();
                    }
                }
            }
        }
        probe()
    }

    pub(super) async fn read_settled_sandbox_pod(
        &self,
        pod_name: &str,
        reflector_wait: Duration,
    ) -> Option<Arc<SandboxPodView>> {
        self.read_cached_sandbox_pod_for_uid(
            pod_name,
            None,
            reflector_wait,
            CacheTrustPolicy::SettledOrHealthyWatch,
        )
        .await
    }

    pub(in crate::controllers::substrate::kubernetes::pod_ops) async fn read_cached_sandbox_pod_for_uid(
        &self,
        pod_name: &str,
        expected_uid: Option<&str>,
        reflector_wait: Duration,
        policy: CacheTrustPolicy,
    ) -> Option<Arc<SandboxPodView>> {
        if let Some(pod) = self.lookup_cached_pod(pod_name, expected_uid, policy) {
            crate::metrics::sandbox::api::read_sandbox_pod_outcome("cache_settled");
            return Some(pod);
        }
        if !self.pod_reflector_watch_healthy() || reflector_wait.is_zero() {
            crate::metrics::sandbox::api::read_sandbox_pod_outcome("get_fallback");
            return None;
        }
        if let Some(pod) = self
            .await_cached(pod_name, reflector_wait, || {
                self.lookup_cached_pod(pod_name, expected_uid, policy)
            })
            .await
        {
            crate::metrics::sandbox::api::read_sandbox_pod_outcome("event_settled");
            return Some(pod);
        }
        crate::metrics::sandbox::api::read_sandbox_pod_outcome("get_fallback");
        None
    }

    /// Observe a claimed warm-pool pod with reflector catch-up and a bounded
    /// degraded-reflector `GET` fallback.
    ///
    /// Uses [`CacheTrustPolicy::HealthyWatchOnly`] so a pod that died during a
    /// watch disconnect is verified via `GET` rather than adopted from stale
    /// cache. When a healthy reflector still holds a pre-`Running` snapshot of
    /// the claimed pod's UID after `budgets.reflector_wait`, returns
    /// [`PooledClaimPodObservation::ReflectorLagging`] without issuing an
    /// apiserver `GET` so callers release or retry the slot rather than
    /// retiring healthy warm capacity on reflector lag.
    pub(in crate::controllers::substrate::kubernetes) async fn read_pooled_claim_pod(
        &self,
        claim: &PooledExecutionClaim,
        error_context: &str,
    ) -> Result<PooledClaimPodObservation, SubstrateError> {
        let mut waited_for_reflector = false;
        self.read_pooled_claim_pod_with_wait(
            claim,
            self.budgets.reflector_wait,
            &mut waited_for_reflector,
            error_context,
        )
        .await
    }

    pub(in crate::controllers::substrate::kubernetes) async fn read_pooled_claim_pod_with_wait(
        &self,
        claim: &PooledExecutionClaim,
        reflector_wait: Duration,
        waited_for_reflector: &mut bool,
        error_context: &str,
    ) -> Result<PooledClaimPodObservation, SubstrateError> {
        let authoritative_hit = || {
            self.lookup_cached_pod(&claim.pod_name, None, CacheTrustPolicy::HealthyWatchOnly)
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
        if let Some(pod) =
            self.lookup_cached_pod(&claim.pod_name, None, CacheTrustPolicy::HealthyWatchOnly)
        {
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
            .fetch_sandbox_pod_bounded(&claim.pod_name, error_context)
            .await?;
        Ok(PooledClaimPodObservation::Observed(pod))
    }

    pub(in crate::controllers::substrate::kubernetes) async fn fetch_sandbox_pod_bounded(
        &self,
        pod_name: &str,
        error_context: &str,
    ) -> Result<Option<Arc<SandboxPodView>>, SubstrateError> {
        let observed = timeout(
            self.budgets.readiness_pod_get,
            fetch_sandbox_pod_uncached(&self.k8s, pod_name),
        )
        .await
        .map_err(|_| {
            tracing::warn!(
                pod_name,
                error_context,
                timeout_ms = self.budgets.readiness_pod_get.as_millis(),
                "bounded Kubernetes pod GET timed out; failing fast"
            );
            kube_api_unavailable(
                error_context,
                format_args!(
                    "pod read timed out after {:?}",
                    self.budgets.readiness_pod_get
                ),
            )
        })?;
        Self::classify_fail_fast_pod_get(observed, error_context)
    }

    pub(in crate::controllers::substrate::kubernetes) async fn fetch_sandbox_pod_until_deadline(
        &self,
        pod_name: &str,
        outer_deadline: Instant,
        error_context: &str,
    ) -> Result<PodGet, SubstrateError> {
        let now = Instant::now();
        if now >= outer_deadline {
            return Ok(PodGet::DeadlineElapsed);
        }
        let get_deadline = now + self.budgets.readiness_pod_get;
        let effective_deadline = outer_deadline.min(get_deadline);
        let observed = match timeout_at(
            effective_deadline,
            fetch_sandbox_pod_uncached(&self.k8s, pod_name),
        )
        .await
        {
            Ok(observed) => observed,
            Err(_) if get_deadline < outer_deadline => {
                tracing::warn!(
                    pod_name,
                    error_context,
                    timeout_ms = self.budgets.readiness_pod_get.as_millis(),
                    "bounded Kubernetes pod GET timed out; failing fast"
                );
                return Err(kube_api_unavailable(
                    error_context,
                    format_args!(
                        "pod read timed out after {:?}",
                        self.budgets.readiness_pod_get
                    ),
                ));
            }
            Err(_) => {
                tracing::debug!(pod_name, "readiness pod GET hit phase deadline");
                return Ok(PodGet::DeadlineElapsed);
            }
        };
        Self::classify_fail_fast_pod_get(observed, error_context).map(PodGet::Observed)
    }

    fn classify_fail_fast_pod_get(
        observed: Result<Option<Arc<SandboxPodView>>, KubeError>,
        error_context: &str,
    ) -> Result<Option<Arc<SandboxPodView>>, SubstrateError> {
        observed.map_err(|err| {
            if is_kube_api_throttling_error(&err) {
                kube_api_unavailable(error_context, format_args!("throttling: {err}"))
            } else if is_transient_kube_read_error(&err) {
                kube_api_unavailable(error_context, format_args!("transient failure: {err}"))
            } else {
                SubstrateError::Failed {
                    message: format!("{error_context}: {err}"),
                }
            }
        })
    }

    /// Bound direct pod GETs against `readiness_deadline` and
    /// `budgets.readiness_pod_get`.
    ///
    /// - When `readiness_deadline` is `Some(deadline)`, expiry of `deadline`
    ///   itself returns `Ok(PodGet::DeadlineElapsed)` (an unknown observation,
    ///   never an authoritative 404) so the readiness caller reports its
    ///   phase-deadline `504` timeout, while expiry of `readiness_pod_get`
    ///   *before* `deadline` fails fast with retryable
    ///   `SubstrateError::Unavailable` (`503`).
    /// - When `readiness_deadline` is `None`, the call is still bounded by
    ///   `budgets.readiness_pod_get` and classifies `429`/`408`/`5xx`/transport
    ///   errors and timeouts as retryable `SubstrateError::Unavailable` (`503`)
    ///   rather than stalling indefinitely (`kube_client::Config` disables
    ///   `read_timeout`).
    pub(super) async fn get_pod_for_resolution(
        &self,
        pod_name: &str,
        readiness_deadline: Option<Instant>,
        error_context: &str,
    ) -> Result<PodGet, SubstrateError> {
        if let Some(deadline) = readiness_deadline {
            return self
                .fetch_sandbox_pod_until_deadline(pod_name, deadline, error_context)
                .await;
        }

        self.fetch_sandbox_pod_bounded(pod_name, error_context)
            .await
            .map(PodGet::Observed)
    }
}
