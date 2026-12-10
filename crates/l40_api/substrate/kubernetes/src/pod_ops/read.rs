//! Pod read paths: cached and uncached sandbox pod reads, pod IP resolution,
//! and remembering the node a resolved pod landed on.

use super::*;
use crate::wait_ready::{
    PodGet, PodProxyWaitTarget, ReadinessFallbackPermit, cached_settles_pre_ip,
};

const SUCCEEDED_POD_SUSPEND_PUBLICATION_GRACE: Duration = Duration::from_secs(180);

#[derive(Debug)]
pub(crate) enum ReadinessFallback {
    Ip((PodIp, PodIpSource), Option<u64>),
    PendingAlive,
    TerminalOrAbsent,
    DeferredInGrace,
    TimedOut { dispatched_get: bool },
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct ReadinessPersistedState(
    pub(crate) Option<String>,
    pub(crate) Option<String>,
    pub(crate) Option<time::OffsetDateTime>,
    pub(crate) bool,
);
impl ReadinessPersistedState {
    fn from_row(r: &ActiveExecutionStatusRow) -> Self {
        let allows = crate::store::sandbox_allows_fenced_node_placement(&r.lifecycle);
        Self(
            r.placed_worker_node(),
            r.pod_uid.as_ref().map(|u| u.to_string()),
            Some(r.updated_at),
            allows,
        )
    }
}
#[derive(Default)]
struct ReadinessResolveObs {
    timed_out: bool,
    alive_observed: bool,
    dispatched_get: bool,
    dispatched_healthy_unseen: bool,
    deferred_in_grace: bool,
    cleanup_failed: bool,
    fallback_since: Option<Instant>,
    resource_version: Option<u64>,
    checked_term: Option<super::wait_ready::TermKey>,
    expected_ip: Option<String>,
    persisted_state: Option<ReadinessPersistedState>,
}

#[derive(Clone, Copy)]
enum ReadinessLookupMode<'a> {
    TeardownSettled,
    SettledOrGet {
        deadline: Option<(Instant, Option<&'a PodProxyWaitTarget<'a>>)>,
        permit: Option<&'a ReadinessFallbackPermit>,
    },
    CachedPrecheck {
        deadline: Instant,
        target: &'a PodProxyWaitTarget<'a>,
    },
    ImmediateGetFallback {
        deadline: Instant,
        bypass_settled_cache: bool,
        for_terminal_or_absent: bool,
        skipped_cached: Option<&'a (super::wait_ready::PodVersion, Instant)>,
        permit: &'a ReadinessFallbackPermit,
        target: &'a PodProxyWaitTarget<'a>,
        observed: &'a tokio::sync::watch::Sender<Option<SandboxPodView>>,
    },
}

impl<'a> ReadinessLookupMode<'a> {
    fn deadline_and_target(self) -> Option<(Instant, Option<&'a PodProxyWaitTarget<'a>>)> {
        match self {
            Self::TeardownSettled => None,
            Self::SettledOrGet { deadline, .. } => deadline,
            Self::CachedPrecheck { deadline, target }
            | Self::ImmediateGetFallback {
                deadline, target, ..
            } => Some((deadline, Some(target))),
        }
    }

    fn held_permit(self) -> Option<&'a ReadinessFallbackPermit> {
        match self {
            Self::ImmediateGetFallback { permit, .. } => Some(permit),
            Self::SettledOrGet { permit, .. } => permit,
            Self::TeardownSettled | Self::CachedPrecheck { .. } => None,
        }
    }
}

/// Failure observed by a shared in-flight single-pod `GET` in
/// `KubernetesSubstrate::pod_get_coalescer`.
#[derive(Debug)]
pub(crate) enum PodGetFailure {
    Kube(KubeError),
    TimedOut(Duration),
}

enum CoalescedPodGetError {
    Shared(Arc<PodGetFailure>),
    CallerDeadlineElapsed,
}

enum CoalescedPodGet {
    Owned(Option<Arc<SandboxPodView>>),
    Joined(Option<Arc<SandboxPodView>>),
}

impl CoalescedPodGet {
    fn into_pod(self) -> Option<Arc<SandboxPodView>> {
        match self {
            Self::Owned(pod) | Self::Joined(pod) => pod,
        }
    }
}

use super::super::store::{
    ActiveExecutionStatusRow, ExpectedExecutionPod, ExpectedPodFence, FencedPodMetadataOutcome,
};
#[derive(Debug, Clone)]
pub(in super::super) struct LiveExecutionSnapshot(
    pub Option<String>,
    pub time::OffsetDateTime,
    pub Option<String>,
    pub Option<String>,
    pub bool,
    pub bool,
);
impl LiveExecutionSnapshot {
    pub(in super::super) fn pod_fence(&self) -> ExpectedPodFence<'_> {
        ExpectedPodFence(self.0.as_deref(), Some(self.1))
    }
    pub(in super::super) fn to_persisted_state(&self) -> ReadinessPersistedState {
        ReadinessPersistedState(self.2.clone(), self.0.clone(), Some(self.1), self.4)
    }
}
struct ResolvedNodeDetails<'a>(&'a str, String, NodeId, String, Option<Ec2InstanceId>);
impl<'a> ResolvedNodeDetails<'a> {
    fn to_pod_placement(&'a self, sandbox_id: SandboxId) -> PodNodePlacement<'a> {
        PodNodePlacement {
            sandbox_id,
            node_name: self.0,
            node_uid: &self.1,
            node_id: self.2,
            role: SpaceNodeRole::Worker,
            address: Some(&self.3),
            instance_id: self.4.as_ref(),
        }
    }
}
fn ip_matches_expected(pod: &SandboxPodView, expected_ip: Option<&str>) -> bool {
    assigned_pod_ip(pod)
        .ok()
        .flatten()
        .zip(expected_ip)
        .is_none_or(|(ip, e)| ip.to_string() == e)
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ResolutionGetKind<'a> {
    /// Normal cache-miss fallback: shares an in-flight per-pod `GET` via
    /// [`KubernetesSubstrate::fetch_sandbox_pod_bounded`], reconfirming with a
    /// fresh `GET` when `expected_uid` disagrees with the coalesced `Some(pod)`
    /// or when a `SettledOnly` caller joined a `GET` that observed an unsettled
    /// `Pending` pod before the caller entered.
    CoalescedFallback {
        expected_uid: Option<&'a str>,
        policy: CacheTrustPolicy,
    },
    /// Lifecycle confirmation before mutating tracking or deleting a terminal
    /// pod: issues a fresh bounded `GET` started after the observation being
    /// verified so it never inherits a pre-create or pre-replacement response
    /// from an earlier coalesced caller.
    FreshConfirmation,
}

/// How [`KubernetesSubstrate::lookup_cached_pod`] decides whether a cached
/// [`SandboxPodView`] is authoritative while the reflector watch is healthy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CacheTrustPolicy {
    /// Trusts settled entries (`status.podIP`, terminal phase, or unbound
    /// `Pending+Unschedulable`) on a healthy watch; unsettled `Pending` waits
    /// on `pod_events` up to `reflector_wait` and then falls through to `GET`.
    SettledOnly,
    /// Trusts all cached entries (including `Pending`) while the reflector
    /// watch is healthy; degraded or mid-re-list watches fall through to `GET`.
    SettledOrHealthyWatch,
}

/// Whether a [`CacheTrustPolicy::SettledOnly`] caller that joined an already
/// in-flight `GET` must reconfirm with a fresh `GET`. Unlike a post-entry
/// reflector observation, a pre-caller `Pending` response — including unbound
/// `Pending + Unschedulable` — could bind before the caller entered; only an
/// assigned `PodIp` or terminal phase is monotone across that window.
fn settled_only_join_needs_recheck(pod: &SandboxPodView) -> bool {
    assigned_pod_ip(pod).ok().flatten().is_none() && terminal_pod_phase(pod).is_none()
}

pub(super) fn classify_kube_read_error(err: &KubeError, error_context: &str) -> SubstrateError {
    if is_kube_api_throttling_error(err) {
        kube_api_unavailable(error_context, format_args!("throttling: {err}"))
    } else if is_transient_kube_read_error(err) {
        kube_api_unavailable(error_context, format_args!("transient failure: {err}"))
    } else {
        SubstrateError::Failed {
            message: format!("{error_context}: {err}"),
        }
    }
}

fn pod_get_timeout_kube_error(budget: Duration) -> KubeError {
    KubeError::Service(Box::new(std::io::Error::new(
        std::io::ErrorKind::TimedOut,
        format!("pod read timed out after {budget:?}"),
    )))
}

fn shared_pod_get_kube_error(err: Arc<PodGetFailure>) -> KubeError {
    match Arc::try_unwrap(err) {
        Ok(PodGetFailure::Kube(kube_err)) => kube_err,
        Ok(PodGetFailure::TimedOut(budget)) => pod_get_timeout_kube_error(budget),
        Err(shared) => match shared.as_ref() {
            PodGetFailure::Kube(KubeError::Api(status)) => KubeError::Api(status.clone()),
            PodGetFailure::Kube(other) if is_transient_kube_read_error(other) => {
                KubeError::Service(Box::new(std::io::Error::other(other.to_string())))
            }
            PodGetFailure::Kube(other) => KubeError::Api(
                kube::core::Status::failure(&other.to_string(), "ClientError")
                    .with_code(400)
                    .boxed(),
            ),
            PodGetFailure::TimedOut(budget) => pod_get_timeout_kube_error(*budget),
        },
    }
}

pub(super) fn terminal_cleanup_phase_after_uncached_check(
    cached_phase: TerminalPodPhase,
    authoritative_pod: Option<&SandboxPodView>,
) -> Option<TerminalPodPhase> {
    match authoritative_pod {
        Some(pod) => terminal_pod_phase(pod),
        None => Some(cached_phase),
    }
}

pub(super) fn succeeded_pod_publication_grace_remaining(
    pod: &SandboxPodView,
    now: jiff::Timestamp,
) -> Option<Duration> {
    if terminal_pod_phase(pod) != Some(TerminalPodPhase::Succeeded) {
        return None;
    }
    let finished_at = pod
        .container_statuses()
        .all()
        .filter_map(|state| state.terminated.as_ref()?.finished_at)
        .max()?;
    let grace = jiff::SignedDuration::from_secs(
        i64::try_from(SUCCEEDED_POD_SUSPEND_PUBLICATION_GRACE.as_secs()).ok()?,
    );
    let deadline = finished_at.checked_add(grace).ok()?;
    let remaining = deadline.duration_since(now);
    Some(
        Duration::try_from(remaining)
            .ok()?
            .min(SUCCEEDED_POD_SUSPEND_PUBLICATION_GRACE),
    )
}

impl KubernetesSubstrate {
    /// The cached view of `pod_name`, shared with the store rather than
    /// copied: the `Arc` is a refcount bump, not a deep clone.
    pub fn lookup_sandbox_pod(&self, pod_name: &str) -> Option<Arc<SandboxPodView>> {
        let key = ObjectRef::<SandboxPodView>::new(pod_name).within(&self.k8s.sandbox_namespace);
        self.pod_store.get(&key)
    }

    /// Read a sandbox pod directly from the apiserver, bypassing the
    /// reflector cache, bounded by `readiness_pod_get` so an API server that
    /// doesn't answer fails the caller retryably instead of holding it.
    pub(crate) async fn read_sandbox_pod_uncached_bounded(
        &self,
        pod_name: &str,
    ) -> Result<Option<Arc<SandboxPodView>>, KubeError> {
        let budget = self.budgets.readiness_pod_get;
        match timeout(budget, fetch_sandbox_pod_uncached(&self.k8s, pod_name)).await {
            Ok(result) => result,
            Err(_) => {
                tracing::warn!(
                    pod_name,
                    timeout_ms = budget.as_millis(),
                    "bounded Kubernetes pod GET timed out; failing fast"
                );
                Err(pod_get_timeout_kube_error(budget))
            }
        }
    }

    /// Read a sandbox pod directly from the apiserver, bypassing the
    /// reflector cache. Use on paths that must verify cached terminal state
    /// before deleting a carrier pod.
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

    /// Reads a sandbox pod with cache-first, event-wait, bounded-and-coalesced
    /// kube-apiserver `GET` fallback semantics, trusting `Pending` entries
    /// while the reflector watch is healthy.
    ///
    /// Callers that require an IP-settled view even on a healthy watch (such as
    /// warm-pool claim checks, unfenced teardown runtime probes, and legacy
    /// wake binding) call [`Self::read_sandbox_pod_settled`] or
    /// [`Self::resolve_pod_instance_settled`].
    pub async fn read_sandbox_pod(
        &self,
        pod_name: &str,
    ) -> Result<Option<Arc<SandboxPodView>>, KubeError> {
        self.read_sandbox_pod_with_policy(pod_name, CacheTrustPolicy::SettledOrHealthyWatch)
            .await
    }

    /// Reads `pod_name` trusting the reflector cache only once the cached
    /// status is settled on a healthy watch, falling back to a bounded,
    /// coalesced `GET` on unsettled `Pending` entries or an unhealthy watch.
    pub(crate) async fn read_sandbox_pod_settled(
        &self,
        pod_name: &str,
    ) -> Result<Option<Arc<SandboxPodView>>, KubeError> {
        self.read_sandbox_pod_with_policy(pod_name, CacheTrustPolicy::SettledOnly)
            .await
    }

    async fn read_sandbox_pod_with_policy(
        &self,
        pod_name: &str,
        policy: CacheTrustPolicy,
    ) -> Result<Option<Arc<SandboxPodView>>, KubeError> {
        if let Some(pod) = self
            .read_cached_sandbox_pod_for_uid(pod_name, None, self.budgets.reflector_wait, policy)
            .await
        {
            return Ok(Some(pod));
        }
        let budget = self.budgets.readiness_pod_get;
        let outcome = self
            .coalesced_pod_get(pod_name, Instant::now() + budget)
            .await
            .map_err(|err| match err {
                CoalescedPodGetError::Shared(shared) => {
                    if let PodGetFailure::TimedOut(elapsed) = shared.as_ref() {
                        tracing::warn!(
                            pod_name,
                            timeout_ms = elapsed.as_millis(),
                            "bounded Kubernetes pod GET timed out; failing fast"
                        );
                    }
                    shared_pod_get_kube_error(shared)
                }
                CoalescedPodGetError::CallerDeadlineElapsed => {
                    tracing::warn!(
                        pod_name,
                        timeout_ms = budget.as_millis(),
                        "bounded Kubernetes pod GET timed out; failing fast"
                    );
                    pod_get_timeout_kube_error(budget)
                }
            })?;
        if let CoalescedPodGet::Joined(Some(ref pod)) = outcome
            && policy == CacheTrustPolicy::SettledOnly
            && settled_only_join_needs_recheck(pod)
        {
            return match timeout(budget, fetch_sandbox_pod_uncached(&self.k8s, pod_name)).await {
                Ok(result) => result,
                Err(_) => {
                    tracing::warn!(
                        pod_name,
                        timeout_ms = budget.as_millis(),
                        "bounded Kubernetes pod GET timed out; failing fast"
                    );
                    Err(pod_get_timeout_kube_error(budget))
                }
            };
        }
        Ok(outcome.into_pod())
    }

    /// Cache-first pod read under [`CacheTrustPolicy::SettledOnly`] whose
    /// fallback is a fresh bounded `GET`, filtered to `expected_uid` when set.
    ///
    /// Used before reusing annotations stamped on an existing restore pod so a
    /// deleted `Pending` pod still lingering in the reflector cache cannot mask
    /// a newer remote snapshot in Postgres.
    pub(crate) async fn read_sandbox_pod_settled_bounded(
        &self,
        pod_name: &str,
        expected_uid: Option<&str>,
        error_context: &str,
    ) -> Result<Option<Arc<SandboxPodView>>, SubstrateError> {
        if let Some(pod) = self
            .read_cached_sandbox_pod_for_uid(
                pod_name,
                expected_uid,
                self.budgets.reflector_wait,
                CacheTrustPolicy::SettledOnly,
            )
            .await
        {
            return Ok(Some(pod));
        }
        Ok(self
            .fetch_sandbox_pod_fresh_bounded(pod_name, error_context)
            .await?
            .filter(|pod| expected_uid.is_none_or(|uid| pod.uid() == Some(uid))))
    }

    fn healthy_pod_watch_generation(&self) -> Option<u64> {
        self.pod_client_index
            .healthy_watch_generation(self.pod_reflector_ready.is_ready())
    }

    pub(crate) fn pod_reflector_watch_healthy(&self) -> bool {
        self.healthy_pod_watch_generation().is_some()
    }

    /// Look up a cached pod under `policy`, bracketing `pod_store` with
    /// `healthy_pod_watch_generation` so a watch fault or re-list between the
    /// two samples invalidates cache trust. Retries once if a re-list finished
    /// mid-sample (`InitDone` updates `pod_store` before bumping generation).
    fn lookup_cached_pod(
        &self,
        pod_name: &str,
        expected_uid: Option<&str>,
        policy: CacheTrustPolicy,
    ) -> Option<Arc<SandboxPodView>> {
        for _ in 0..2 {
            let gen_before = self.healthy_pod_watch_generation();
            let pod = self.lookup_sandbox_pod(pod_name);
            let gen_after = self.healthy_pod_watch_generation();
            if gen_before.is_some()
                && gen_before == gen_after
                && let Some(pod) = pod
                && expected_uid.is_none_or(|expected| pod.uid() == Some(expected))
                && (policy == CacheTrustPolicy::SettledOrHealthyWatch
                    || pod_status_is_settled(&pod))
            {
                return Some(pod);
            }
            if gen_before == gen_after || gen_after.is_none() {
                return None;
            }
        }
        None
    }

    /// Re-evaluates `probe` when the reflector signals `pod_name`, a whole-store
    /// relist or watch-error transition, or `Lagged` until it yields, the watch
    /// turns unhealthy, or `wait` elapses; probes once more before giving up.
    async fn await_cached<T>(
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
                    Ok(Ok(super::pod_reflector::PodEventSignal::Pod(event_pod_name)))
                        if event_pod_name != pod_name =>
                    {
                        if !self.pod_reflector_watch_healthy() || Instant::now() >= deadline {
                            return probe();
                        }
                    }
                    Ok(Ok(
                        super::pod_reflector::PodEventSignal::Pod(_)
                        | super::pod_reflector::PodEventSignal::Relisted
                        | super::pod_reflector::PodEventSignal::CacheDegraded,
                    ))
                    | Ok(Err(tokio::sync::broadcast::error::RecvError::Lagged(_))) => {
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

    pub(crate) async fn read_cached_sandbox_pod_for_uid(
        &self,
        pod_name: &str,
        expected_uid: Option<&str>,
        reflector_wait: Duration,
        policy: CacheTrustPolicy,
    ) -> Option<Arc<SandboxPodView>> {
        self.read_cached_sandbox_pod_for_uid_with_await(
            pod_name,
            expected_uid,
            reflector_wait,
            policy,
        )
        .await
        .0
    }

    async fn read_cached_sandbox_pod_for_uid_with_await(
        &self,
        pod_name: &str,
        expected_uid: Option<&str>,
        reflector_wait: Duration,
        policy: CacheTrustPolicy,
    ) -> (Option<Arc<SandboxPodView>>, bool) {
        if let Some(pod) = self.lookup_cached_pod(pod_name, expected_uid, policy) {
            crate::metrics::sandbox::api::read_sandbox_pod_outcome("cache_settled");
            return (Some(pod), false);
        }
        if !self.pod_reflector_watch_healthy() || reflector_wait.is_zero() {
            crate::metrics::sandbox::api::read_sandbox_pod_outcome("get_fallback");
            return (None, false);
        }
        if let Some(pod) = self
            .await_cached(pod_name, reflector_wait, || {
                self.lookup_cached_pod(pod_name, expected_uid, policy)
            })
            .await
        {
            crate::metrics::sandbox::api::read_sandbox_pod_outcome("event_settled");
            return (Some(pod), true);
        }
        crate::metrics::sandbox::api::read_sandbox_pod_outcome("get_fallback");
        (None, true)
    }

    async fn coalesced_pod_get(
        &self,
        pod_name: &str,
        caller_deadline: Instant,
    ) -> Result<CoalescedPodGet, CoalescedPodGetError> {
        let owner_budget = self.budgets.readiness_pod_get;
        for _ in 0..2 {
            if Instant::now() >= caller_deadline {
                return Err(CoalescedPodGetError::CallerDeadlineElapsed);
            }
            let k8s = self.k8s.clone();
            let name = pod_name.to_owned();
            match self
                .pod_get_coalescer
                .join_or_start(pod_name.to_owned(), caller_deadline, move || async move {
                    match timeout(owner_budget, fetch_sandbox_pod_uncached(&k8s, &name)).await {
                        Ok(Ok(pod)) => Ok(pod),
                        Ok(Err(err)) => Err(PodGetFailure::Kube(err)),
                        Err(_) => Err(PodGetFailure::TimedOut(owner_budget)),
                    }
                })
                .await
            {
                Ok(pplx_space_work_coalescer::WorkOutcome::Owned(pod)) => {
                    return Ok(CoalescedPodGet::Owned(pod));
                }
                Ok(pplx_space_work_coalescer::WorkOutcome::Joined(pod)) => {
                    return Ok(CoalescedPodGet::Joined(pod));
                }
                Ok(pplx_space_work_coalescer::WorkOutcome::Failed { error, .. }) => {
                    return Err(CoalescedPodGetError::Shared(error));
                }
                Err(pplx_space_work_coalescer::JoinError::DeadlineElapsed) => {
                    return Err(CoalescedPodGetError::CallerDeadlineElapsed);
                }
                Err(pplx_space_work_coalescer::JoinError::RunAbandoned)
                    if Instant::now() < caller_deadline => {}
                Err(pplx_space_work_coalescer::JoinError::RunAbandoned) => {
                    return Err(CoalescedPodGetError::CallerDeadlineElapsed);
                }
            }
        }
        Err(CoalescedPodGetError::CallerDeadlineElapsed)
    }

    async fn fetch_sandbox_pod_coalesced(
        &self,
        pod_name: &str,
        error_context: &str,
    ) -> Result<CoalescedPodGet, SubstrateError> {
        let budget = self.budgets.readiness_pod_get;
        self.coalesced_pod_get(pod_name, Instant::now() + budget)
            .await
            .map_err(|err| match err {
                CoalescedPodGetError::Shared(shared) => match shared.as_ref() {
                    PodGetFailure::Kube(kube_err) => {
                        classify_kube_read_error(kube_err, error_context)
                    }
                    PodGetFailure::TimedOut(elapsed) => {
                        self.bounded_pod_get_timed_out(pod_name, error_context, *elapsed)
                    }
                },
                CoalescedPodGetError::CallerDeadlineElapsed => {
                    self.bounded_pod_get_timed_out(pod_name, error_context, budget)
                }
            })
    }

    fn bounded_pod_get_timed_out(
        &self,
        pod_name: &str,
        error_context: &str,
        budget: Duration,
    ) -> SubstrateError {
        tracing::warn!(
            pod_name,
            error_context,
            timeout_ms = budget.as_millis(),
            "bounded Kubernetes pod GET timed out; failing fast"
        );
        kube_api_unavailable(
            error_context,
            format_args!("pod read timed out after {budget:?}"),
        )
    }

    async fn fetch_sandbox_pod_fresh_bounded(
        &self,
        pod_name: &str,
        error_context: &str,
    ) -> Result<Option<Arc<SandboxPodView>>, SubstrateError> {
        let budget = self.budgets.readiness_pod_get;
        match timeout(budget, fetch_sandbox_pod_uncached(&self.k8s, pod_name)).await {
            Ok(Ok(pod)) => Ok(pod),
            Ok(Err(kube_err)) => Err(classify_kube_read_error(&kube_err, error_context)),
            Err(_) => Err(self.bounded_pod_get_timed_out(pod_name, error_context, budget)),
        }
    }

    /// Bounded (`budgets.readiness_pod_get`), per-pod-coalesced single-pod
    /// `GET` that maps `429`/`408`/`5xx`/transport errors and `GET` timeouts to
    /// [`SubstrateError::KubeApiUnavailable`] via [`kube_api_unavailable`], reconfirming
    /// via a fresh bounded `GET` on UID mismatch or when a `SettledOnly` caller
    /// joins a pre-caller non-terminal pod without an assigned IP (including an
    /// unbound `Pending + Unschedulable` pod that could bind before the caller
    /// arrived).
    pub(crate) async fn fetch_sandbox_pod_bounded(
        &self,
        pod_name: &str,
        expected_uid: Option<&str>,
        policy: CacheTrustPolicy,
        error_context: &str,
    ) -> Result<Option<Arc<SandboxPodView>>, SubstrateError> {
        self.fetch_sandbox_pod_for_ip(pod_name, error_context, expected_uid, None, policy)
            .await
    }
    async fn fetch_sandbox_pod_for_ip(
        &self,
        pod_name: &str,
        error_context: &str,
        expected_uid: Option<&str>,
        recorded_ip: Option<&str>,
        policy: CacheTrustPolicy,
    ) -> Result<Option<Arc<SandboxPodView>>, SubstrateError> {
        let coalesced = self
            .fetch_sandbox_pod_coalesced(pod_name, error_context)
            .await?;
        let uid_mismatched =
            |pod: &SandboxPodView| expected_uid.is_some_and(|uid| pod.uid() != Some(uid));
        let ip_mismatched = |pod: &SandboxPodView| {
            let observed = assigned_pod_ip(pod).ok().flatten().map(|ip| ip.to_string());
            recorded_ip.is_some_and(|rec| observed.as_deref() != Some(rec))
        };
        let joined_needs_fresh = |pod: &SandboxPodView| {
            uid_mismatched(pod)
                || ip_mismatched(pod)
                || (policy == CacheTrustPolicy::SettledOnly && settled_only_join_needs_recheck(pod))
        };
        match &coalesced {
            CoalescedPodGet::Owned(Some(pod)) if uid_mismatched(pod) => {
                self.fetch_sandbox_pod_fresh_bounded(pod_name, error_context)
                    .await
            }
            CoalescedPodGet::Joined(Some(pod)) if joined_needs_fresh(pod) => {
                self.fetch_sandbox_pod_fresh_bounded(pod_name, error_context)
                    .await
            }
            _ => Ok(coalesced.into_pod()),
        }
    }

    /// A readiness-slice budget expiry is an unknown observation (`PodGet::TimedOut`),
    /// never an authoritative 404 — cancelling the hung readiness request at
    /// `deadline` so post-budget cleanup reads observe fresh apiserver state, and
    /// keeping `kube_error_for_substrate`'s `Timeout` classification so create
    /// readiness still preserves an already-reachable node runtime on transient
    /// apiserver faults — while non-readiness reads fail fast as `Unavailable`
    /// (coalesced via [`Self::fetch_sandbox_pod_bounded`] on cache-miss reads,
    /// or fresh via [`Self::fetch_sandbox_pod_fresh_bounded`] on lifecycle
    /// confirmation checks).
    pub(crate) async fn get_pod_for_resolution(
        &self,
        pod_name: &str,
        deadline: Option<Instant>,
        kind: ResolutionGetKind<'_>,
        error_context: &str,
    ) -> Result<PodGet, SubstrateError> {
        let mode = ReadinessLookupMode::SettledOrGet {
            deadline: deadline.map(|d| (d, None)),
            permit: None,
        };
        self.get_pod_for_mode(pod_name, mode, kind, error_context, &mut None)
            .await
    }

    pub(crate) async fn confirm_live_pod(
        &self,
        pod_name: &str,
        want: Option<&str>,
        deadline: Instant,
        permit: Option<&ReadinessFallbackPermit>,
    ) -> Result<Option<Option<Arc<SandboxPodView>>>, SubstrateError> {
        let mode = ReadinessLookupMode::SettledOrGet {
            deadline: Some((deadline, None)),
            permit,
        };
        self.confirm_live_pod_for_mode(pod_name, want, mode, &mut None)
            .await
    }

    async fn confirm_live_pod_for_mode(
        &self,
        pod_name: &str,
        want: Option<&str>,
        mode: ReadinessLookupMode<'_>,
        obs: &mut Option<&mut ReadinessResolveObs>,
    ) -> Result<Option<Option<Arc<SandboxPodView>>>, SubstrateError> {
        let Some(u) = want else {
            return Ok(Some(None));
        };
        let kind = ResolutionGetKind::FreshConfirmation;
        let why = "failed to confirm Kubernetes sandbox pod";
        match self.get_pod_for_mode(pod_name, mode, kind, why, obs).await {
            Ok(super::super::wait_ready::PodGet::Observed(Some(fp)))
                if fp.uid() == Some(u)
                    && !fp.is_deleting()
                    && terminal_pod_phase(&fp).is_none()
                    && unbound_unschedulable_message(&fp).is_none() =>
            {
                Ok(Some(Some(fp)))
            }
            Ok(super::super::wait_ready::PodGet::Observed(_)) => Ok(Some(None)),
            Ok(super::super::wait_ready::PodGet::TimedOut) => Ok(None),
            Err(e) => Err(e),
        }
    }

    async fn get_pod_for_mode(
        &self,
        pod_name: &str,
        mode: ReadinessLookupMode<'_>,
        kind: ResolutionGetKind<'_>,
        error_context: &str,
        obs: &mut Option<&mut ReadinessResolveObs>,
    ) -> Result<PodGet, SubstrateError> {
        let Some((deadline, target)) = mode.deadline_and_target() else {
            let observed = match kind {
                ResolutionGetKind::CoalescedFallback {
                    expected_uid,
                    policy,
                } => {
                    self.fetch_sandbox_pod_bounded(pod_name, expected_uid, policy, error_context)
                        .await?
                }
                ResolutionGetKind::FreshConfirmation => {
                    self.fetch_sandbox_pod_fresh_bounded(pod_name, error_context)
                        .await?
                }
            };
            return Ok(PodGet::Observed(observed));
        };
        if Instant::now() >= deadline {
            return Ok(PodGet::TimedOut);
        }
        let expected_ip = obs.as_deref().and_then(|o| o.expected_ip.clone());
        let mut settled = None;
        let mut check_unheld = || {
            let ResolutionGetKind::CoalescedFallback { expected_uid, .. } = kind else {
                return false;
            };
            let nr = matches!(mode, ReadinessLookupMode::CachedPrecheck { .. })
                && expected_uid.is_some();
            settled = mode
                .held_permit()
                .is_none()
                .then(|| {
                    self.lookup_cached_pod(pod_name, expected_uid, CacheTrustPolicy::SettledOnly)
                        .or_else(|| {
                            nr.then(|| {
                                self.lookup_cached_pod(
                                    pod_name,
                                    expected_uid,
                                    CacheTrustPolicy::SettledOrHealthyWatch,
                                )
                            })
                            .flatten()
                        })
                })
                .flatten()
                .filter(|p| {
                    target.is_some_and(|t| t.names(p))
                        && ip_matches_expected(p, expected_ip.as_deref())
                });
            settled.is_some()
        };
        let (mut rx, mut closed) = (self.pod_events.subscribe(), self.pod_events.is_closed());
        let _owned_permit;
        if mode.held_permit().is_none() {
            if check_unheld() {
                return Ok(PodGet::Observed(settled));
            }
            match self
                .acquire_readiness_fallback_permit(pod_name, deadline, &mut rx, &mut closed, |_| {
                    check_unheld()
                })
                .await
            {
                Ok(Some(permit)) => _owned_permit = permit,
                Ok(None) => return Ok(PodGet::TimedOut),
                Err(()) => return Ok(PodGet::Observed(settled)),
            }
        }
        let Some(now) = self
            .pace_readiness_fallback_until(
                pod_name,
                deadline,
                &mut rx,
                &mut closed,
                |now, is_closed, on_commit| {
                    if check_unheld() {
                        return true;
                    }
                    if let Some(target) = target
                        && let Some(o) = obs.as_deref_mut().filter(|o| !o.dispatched_get)
                    {
                        let raw_cached = self.lookup_sandbox_pod(pod_name).filter(|p| {
                            target.names(p) && ip_matches_expected(p, expected_ip.as_deref())
                        });
                        let (bypass, for_term, skipped) = match mode {
                            ReadinessLookupMode::ImmediateGetFallback {
                                bypass_settled_cache,
                                for_terminal_or_absent,
                                skipped_cached,
                                ..
                            } => (
                                Some(bypass_settled_cache),
                                for_terminal_or_absent,
                                skipped_cached,
                            ),
                            _ => (None, false, None),
                        };
                        let is_term = for_term
                            || kind == ResolutionGetKind::FreshConfirmation
                            || raw_cached.as_deref().and_then(terminal_pod_phase).is_some();
                        let cached = raw_cached
                            .as_ref()
                            .filter(|p| !super::wait_ready::is_skipped_cached_pod(skipped, p, now));
                        let deg_at =
                            self.pod_reflector_degrade_at(now, is_closed, &mut o.fallback_since);
                        if let Some(bypass_settled) = bypass
                            && !is_term
                            && (deg_at.is_some_and(|due| now < due)
                                || cached.is_some_and(|p| {
                                    if bypass_settled {
                                        deg_at.is_none()
                                    } else {
                                        cached_settles_pre_ip(p, deg_at.is_none())
                                    }
                                }))
                        {
                            o.deferred_in_grace = true;
                            return true;
                        }
                        if on_commit {
                            o.dispatched_healthy_unseen =
                                !is_term && deg_at.is_none() && raw_cached.is_none();
                        }
                    }
                    false
                },
            )
            .await
        else {
            return Ok(settled.map_or(PodGet::TimedOut, |p| PodGet::Observed(Some(p))));
        };
        if let Some(o) = obs.as_deref_mut() {
            o.dispatched_get = true;
        }
        match tokio::time::timeout_at(
            deadline.min(now + self.budgets.readiness_pod_get),
            fetch_sandbox_pod_uncached(&self.k8s, pod_name),
        )
        .await
        {
            Ok(Ok(observed)) => Ok(PodGet::Observed(observed)),
            Ok(Err(kube_err)) => Err(kube_error_for_substrate(error_context, kube_err)),
            Err(_) => {
                tracing::debug!(pod_name, "readiness pod GET timed out");
                Ok(PodGet::TimedOut)
            }
        }
    }

    pub(in super::super) async fn live_execution_snapshot(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
    ) -> Result<Option<LiveExecutionSnapshot>, SubstrateError> {
        let status = self.store.active_execution_status(sandbox_id).await?;
        let live_row = status.filter(|row| {
            row.generation == generation
                && !is_suspended_lifecycle(&row.lifecycle)
                && !row.records_stopped_runtime_upgrade
                && row.state != ActiveExecutionState::RecoveryFailed
        });
        Ok(live_row.map(|r| {
            let allows = crate::store::sandbox_allows_fenced_node_placement(&r.lifecycle);
            let uid = r.pod_uid.as_ref().map(|u| u.as_str().to_owned());
            let creating = r.state == ActiveExecutionState::Creating;
            LiveExecutionSnapshot(
                uid,
                r.updated_at,
                r.placed_worker_node(),
                r.pod_ip,
                allows,
                creating,
            )
        }))
    }

    /// `retry` states what the calling operation's retry would do; see
    /// [`PlacementRetryDisposition`]. It is a parameter because this helper
    /// serves both `create` (whose retry mints a new sandbox) and
    /// `start`/`wake`/`access` (whose retry converges).
    async fn resolve_pod_node_details<'a>(
        &self,
        pod: &'a SandboxPodView,
        (enabled, retry): (bool, PlacementRetryDisposition),
    ) -> Result<Option<ResolvedNodeDetails<'a>>, SubstrateError> {
        let Some(node_name) = enabled.then(|| assigned_pod_node_name(pod)).flatten() else {
            return Ok(None);
        };
        // Watcher-backed cache is the warm path. Fall back to a direct API
        // get when the reflector hasn't populated this Node yet — startup
        // races and slow API-server lists must not break placement that the
        // scheduler has already committed.
        let node = match self.k8s.caches.node_by_name(node_name) {
            Some(node) => node,
            None => {
                let nodes: Api<Node> = Api::all(self.k8s.client.clone());
                let fetched = nodes.get(node_name).await.map_err(|err| match err {
                    kube::Error::Api(resp) if resp.code == 404 => SubstrateError::Unavailable {
                        message: format!(
                            "Kubernetes node {node_name} no longer exists; cannot preserve node-local sandbox placement"
                        ),
                    },
                    other => match retry {
                        PlacementRetryDisposition::RetryConverges => {
                            super::kube_error_for_substrate(
                                &format!("failed to query Kubernetes node {node_name}"),
                                other,
                            )
                        }
                        PlacementRetryDisposition::RetryDuplicatesExecution => {
                            SubstrateError::Failed {
                                message: format!(
                                    "failed to query Kubernetes node {node_name}: {other}"
                                ),
                            }
                        }
                    },
                })?;
                std::sync::Arc::new(fetched)
            }
        };
        let node_uid = node
            .metadata
            .uid
            .as_deref()
            .ok_or_else(|| SubstrateError::Failed {
                message: format!("Kubernetes node {node_name} has no metadata.uid"),
            })?
            .to_owned();
        let role = SpaceNodeRole::Worker;
        let node_id = space_k8s_node_id(node_name, role.as_str());
        let instance_id = k8s_node_instance_id(&node);
        let address = k8s_node_internal_ip(&node).ok_or_else(|| SubstrateError::Unavailable {
            message: format!(
                "Kubernetes node {node_name} has no InternalIP; cannot authenticate node-local reconciliation"
            ),
        })?;
        Ok(Some(ResolvedNodeDetails(
            node_name,
            node_uid,
            node_id,
            address,
            instance_id,
        )))
    }

    async fn resolve_pod_node_bounded<'a>(
        &self,
        pod: &'a SandboxPodView,
        (enabled, retry): (bool, PlacementRetryDisposition),
    ) -> Result<Option<ResolvedNodeDetails<'a>>, SubstrateError> {
        let fut = self.resolve_pod_node_details(pod, (enabled, retry));
        let res = match tokio::time::timeout(self.budgets.readiness_pod_get, fut).await {
            Ok(r) => r,
            Err(_) => Err(SubstrateError::Timeout {
                message: "timed out querying Kubernetes sandbox pod node".into(),
                phase: None,
            }),
        };
        res.map_err(|err| match retry {
            PlacementRetryDisposition::RetryConverges => err,
            PlacementRetryDisposition::RetryDuplicatesExecution => SubstrateError::Failed {
                message: err.to_string(),
            },
        })
    }

    pub(crate) async fn remember_pod_node_placement(
        &self,
        sandbox_id: SandboxId,
        pod: &SandboxPodView,
        retry: PlacementRetryDisposition,
    ) -> Result<Option<NodeId>, SubstrateError> {
        self.remember_fenced_pod_node_placement(sandbox_id, pod, None, retry)
            .await
    }

    pub(in super::super) async fn remember_fenced_pod_node_placement(
        &self,
        sandbox_id: SandboxId,
        pod: &SandboxPodView,
        expected: Option<ExpectedExecutionPod<'_>>,
        retry: PlacementRetryDisposition,
    ) -> Result<Option<NodeId>, SubstrateError> {
        let Some(d) = self.resolve_pod_node_bounded(pod, (true, retry)).await? else {
            return Ok(None);
        };
        let (node_id, c) = (d.2, pod.client_id());
        let p = d.to_pod_placement(sandbox_id);
        let placed = self
            .store
            .persist_fenced_pod_node_placement(p, expected, c.as_ref(), retry)
            .await?;
        Ok((placed || expected.is_none()).then_some(node_id))
    }

    pub(in super::super) async fn remember_fenced_pod_metadata(
        &self,
        sandbox_id: SandboxId,
        (generation, fence): (i64, ExpectedPodFence<'_>),
        (pod, pod_ip): (&SandboxPodView, Option<&str>),
        (place_worker, retry): (bool, PlacementRetryDisposition),
    ) -> Result<(FencedPodMetadataOutcome, bool), SubstrateError> {
        let d = self
            .resolve_pod_node_bounded(pod, (place_worker, retry))
            .await?;
        let attempted_placement = d.is_some();
        let (placement, c) = (
            d.as_ref().map(|x| x.to_pod_placement(sandbox_id)),
            pod.client_id(),
        );
        let nn = place_worker.then(|| assigned_pod_node_name(pod)).flatten();
        let meta = (pod.uid(), pod_ip, nn, c.as_ref());
        match self
            .store
            .persist_fenced_pod_metadata(sandbox_id, (generation, fence), meta, (placement, retry))
            .await
        {
            Err(SubstrateError::NodeTombstoned { ref message })
                if retry == PlacementRetryDisposition::RetryConverges
                    && message.contains("deferring its registration") =>
            {
                let m = (pod.uid(), pod_ip, None, c.as_ref());
                let out = self
                    .store
                    .persist_fenced_pod_metadata(sandbox_id, (generation, fence), m, (None, retry))
                    .await?;
                Ok((out, false))
            }
            other => {
                let out = other?;
                let rejected = matches!(&out, Some((_, None))) && attempted_placement;
                Ok((out, rejected))
            }
        }
    }

    /// Read-only counterpart to the repairing resolver. Missing, terminal, or
    /// replaced pods belong to recovery; a reachability probe cannot delete
    /// them or change execution tracking while its request can be cancelled.
    pub(crate) async fn resolve_reachable_pod_ip(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<Option<PodIp>, SubstrateError> {
        let Some(row) = self.store.active_execution_status(sandbox_id).await? else {
            return Ok(None);
        };
        // A restoring pod is not reachable for a request: see
        // `join_restore_before_dial`. A stay-stopped upgrade's pod is a
        // placeholder that runs no microVM.
        if is_suspended_lifecycle(&row.lifecycle)
            || is_restoring_lifecycle(&row.lifecycle)
            || row.records_stopped_runtime_upgrade
            || execution_pod_lookup_in_flight(row.state)
            || row.pod_uid.is_none()
            || row.pod_ip.is_none()
        {
            return Ok(None);
        }
        let expected_uid = row.pod_uid.as_ref().map(PodUid::as_str);
        let pod = match self
            .read_cached_sandbox_pod_for_uid(
                &row.pod_name,
                expected_uid,
                self.budgets.reflector_wait,
                CacheTrustPolicy::SettledOrHealthyWatch,
            )
            .await
        {
            Some(pod) => pod,
            None => match self
                .fetch_sandbox_pod_bounded(
                    &row.pod_name,
                    expected_uid,
                    CacheTrustPolicy::SettledOrHealthyWatch,
                    "failed to read reachable sandbox pod",
                )
                .await?
            {
                Some(pod) => pod,
                None => return Ok(None),
            },
        };
        if pod.is_deleting()
            || terminal_pod_phase(&pod).is_some()
            || unbound_unschedulable_message(&pod).is_some()
            || expected_uid != pod.uid()
            || (normalize_lifecycle(&row.lifecycle) == "stopped"
                && pod.has_annotation(SandboxPodKey::RuntimeUpgradeOperationId))
        {
            return Ok(None);
        }
        let address =
            current_pod_ip_with_source(&pod, row.pod_uid.as_ref(), row.pod_ip.as_deref())?;
        // Let the owned path publish changed routing evidence before returning
        // a client; otherwise ingress would repeatedly resolve stale metadata.
        if row.pod_ip != address.map(|(ip, _)| ip.to_string())
            || row.k8s_node_name.as_deref() != assigned_pod_node_name(&pod)
        {
            return Ok(None);
        }
        let Some(address) = address else {
            return Ok(None);
        };
        // An address kubelet has not published is reachable only while the
        // worker behind it reports this execution.
        let target = PodProxyWaitTarget {
            pod_name: row.pod_name.as_str(),
            pod_uid: row.pod_uid.as_ref().map(PodUid::as_str),
            generation: row.generation,
        };
        Ok(self
            .verified_runtime_pod_ip(sandbox_id, address, &target)
            .await
            .ok()
            .flatten())
    }

    pub(crate) async fn resolve_pod_ip(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<Option<PodIp>, SubstrateError> {
        Ok(self
            .resolve_pod_instance(sandbox_id)
            .await?
            .map(|pod| pod.ip))
    }

    pub(crate) async fn resolve_pod_ip_settled(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<Option<PodIp>, SubstrateError> {
        let mode = ReadinessLookupMode::SettledOrGet {
            deadline: None,
            permit: None,
        };
        Ok(self
            .resolve_pod_instance_inner(sandbox_id, mode, None, CacheTrustPolicy::SettledOnly)
            .await?
            .map(|pod| pod.ip))
    }

    /// Bound direct pod GETs without putting the store mutations in the
    /// resolver under the shorter GET timeout. A timed-out read leaves the
    /// IP unresolved so readiness can keep observing the shared reflector.
    /// Only an address for the execution and pod `target` names is returned,
    /// with where it comes from.
    pub(crate) async fn resolve_pod_ip_for_readiness(
        &self,
        sandbox_id: SandboxId,
        target: &PodProxyWaitTarget<'_>,
        deadline: Instant,
        handoff: Option<&super::wait_ready::PreIpHandoff>,
    ) -> Result<Option<(PodIp, PodIpSource)>, SubstrateError> {
        let mode = ReadinessLookupMode::SettledOrGet {
            deadline: Some((deadline, Some(target))),
            permit: None,
        };
        self.resolve_pod_ip_recording_handoff(sandbox_id, target, mode, handoff)
            .await
    }

    pub(crate) async fn resolve_cached_pod_ip_for_readiness(
        &self,
        sandbox_id: SandboxId,
        target: &PodProxyWaitTarget<'_>,
        deadline: Instant,
        handoff: Option<&super::wait_ready::PreIpHandoff>,
    ) -> Result<Option<(PodIp, PodIpSource)>, SubstrateError> {
        let mode = ReadinessLookupMode::CachedPrecheck { deadline, target };
        self.resolve_pod_ip_recording_handoff(sandbox_id, target, mode, handoff)
            .await
    }

    async fn resolve_pod_ip_recording_handoff<'a>(
        &self,
        sandbox_id: SandboxId,
        target: &PodProxyWaitTarget<'a>,
        mode: ReadinessLookupMode<'a>,
        handoff: Option<&super::wait_ready::PreIpHandoff>,
    ) -> Result<Option<(PodIp, PodIpSource)>, SubstrateError> {
        let mut obs = ReadinessResolveObs::default();
        let res = self
            .resolve_pod_ip_with_mode(sandbox_id, target, mode, Some(&mut obs))
            .await;
        if let Some(h) = handoff {
            if obs.dispatched_healthy_unseen {
                h.mark_unseen_get_done();
            }
            if let Some(k) = obs.checked_term {
                h.set_checked_term(k);
            }
            if let Some(ps) = obs.persisted_state {
                h.set_persisted(ps);
            }
            if let Ok(Some((_, PodIpSource::Published))) = res
                && obs.dispatched_get
            {
                h.record_live_get(obs.resource_version);
            }
        }
        res
    }

    pub(crate) async fn fallback_resolve_pod_ip_for_readiness(
        &self,
        sandbox_id: SandboxId,
        target: &PodProxyWaitTarget<'_>,
        (deadline, bypass_settled_cache, for_terminal_or_absent, skipped_cached): (
            Instant,
            bool,
            bool,
            Option<&(super::wait_ready::PodVersion, Instant)>,
        ),
        permit: &ReadinessFallbackPermit,
        observed: &tokio::sync::watch::Sender<Option<SandboxPodView>>,
        (fallback_since, unseen_dispatched): (&mut Option<Instant>, &mut bool),
    ) -> Result<(ReadinessFallback, Option<ReadinessPersistedState>), (SubstrateError, bool)> {
        let mut obs = ReadinessResolveObs {
            fallback_since: *fallback_since,
            ..Default::default()
        };
        let res = self
            .resolve_pod_ip_with_mode(
                sandbox_id,
                target,
                ReadinessLookupMode::ImmediateGetFallback {
                    deadline,
                    bypass_settled_cache,
                    for_terminal_or_absent,
                    skipped_cached,
                    permit,
                    target,
                    observed,
                },
                Some(&mut obs),
            )
            .await;
        *fallback_since = obs.fallback_since;
        *unseen_dispatched = obs.dispatched_healthy_unseen;
        let resolved = res.map_err(|e| (e, obs.cleanup_failed))?;
        let fb = if obs.deferred_in_grace {
            ReadinessFallback::DeferredInGrace
        } else if obs.timed_out {
            ReadinessFallback::TimedOut {
                dispatched_get: obs.dispatched_get,
            }
        } else if let Some(ip) = resolved {
            ReadinessFallback::Ip(ip, obs.resource_version)
        } else if obs.alive_observed {
            ReadinessFallback::PendingAlive
        } else {
            ReadinessFallback::TerminalOrAbsent
        };
        Ok((fb, obs.persisted_state))
    }

    async fn resolve_pod_ip_with_mode<'a>(
        &self,
        sandbox_id: SandboxId,
        target: &PodProxyWaitTarget<'a>,
        mode: ReadinessLookupMode<'a>,
        obs: Option<&mut ReadinessResolveObs>,
    ) -> Result<Option<(PodIp, PodIpSource)>, SubstrateError> {
        Ok(self
            .resolve_pod_instance_inner(sandbox_id, mode, obs, CacheTrustPolicy::SettledOnly)
            .await?
            .filter(|pod| {
                pod.generation == target.generation
                    && target
                        .pod_uid
                        .is_none_or(|uid| pod.pod_uid.as_ref().map(PodUid::as_str) == Some(uid))
            })
            .map(|pod| (pod.ip, pod.source)))
    }

    /// [`Self::resolve_pod_ip`], with the identity of the pod the address
    /// belongs to.
    pub(crate) async fn resolve_pod_instance(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<Option<ResolvedPodInstance>, SubstrateError> {
        self.resolve_pod_instance_inner(
            sandbox_id,
            ReadinessLookupMode::SettledOrGet {
                deadline: None,
                permit: None,
            },
            None,
            CacheTrustPolicy::SettledOrHealthyWatch,
        )
        .await
    }

    /// Like [`Self::resolve_pod_instance`], but requires an IP-settled view on
    /// cached `Pending` entries and keeps a terminating tracked pod's live IP so
    /// teardown callers that treat `Ok(None)` as "no live runtime" re-verify
    /// before skipping RPCs.
    pub(crate) async fn resolve_pod_instance_settled(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<Option<ResolvedPodInstance>, SubstrateError> {
        self.resolve_pod_instance_inner(
            sandbox_id,
            ReadinessLookupMode::TeardownSettled,
            None,
            CacheTrustPolicy::SettledOnly,
        )
        .await
    }

    async fn resolve_pod_instance_inner(
        &self,
        sandbox_id: SandboxId,
        mode: ReadinessLookupMode<'_>,
        mut obs: Option<&mut ReadinessResolveObs>,
        policy: CacheTrustPolicy,
    ) -> Result<Option<ResolvedPodInstance>, SubstrateError> {
        let Some(row) = self.store.active_execution_status(sandbox_id).await? else {
            return Ok(None);
        };
        // A stay-stopped upgrade's pod is a placeholder that runs no microVM,
        // and its execution owns both the in-flight upgrade and any disk
        // backup the upgraded disk still owes; read-side pod resolution must
        // neither dial it nor delete or retire it.
        if is_suspended_lifecycle(&row.lifecycle) || row.records_stopped_runtime_upgrade {
            return Ok(None);
        }
        if let Some(o) = obs.as_deref_mut() {
            o.expected_ip.clone_from(&row.pod_ip);
        }
        let observe_in_flight_readiness_only = match mode {
            ReadinessLookupMode::CachedPrecheck { target, .. }
            | ReadinessLookupMode::ImmediateGetFallback { target, .. } => {
                if row.generation != target.generation {
                    return Ok(None);
                }
                if let (Some(expected_uid), Some(row_uid)) = (target.pod_uid, row.pod_uid.as_ref())
                    && row_uid.as_str() != expected_uid
                {
                    return Ok(None);
                }
                (row.state == ActiveExecutionState::Creating
                    && target.pod_uid.is_some()
                    && row.pod_uid.is_none())
                    || row.state == ActiveExecutionState::Recovering
            }
            ReadinessLookupMode::TeardownSettled | ReadinessLookupMode::SettledOrGet { .. } => {
                false
            }
        };

        let is_teardown = matches!(mode, ReadinessLookupMode::TeardownSettled);
        let uidless_wait_target = mode
            .deadline_and_target()
            .is_some_and(|(_, t)| t.is_none_or(|t| t.pod_uid.is_none()));
        let mut awaited_pod = true;
        let pod = if execution_pod_lookup_in_flight(row.state) && !observe_in_flight_readiness_only
        {
            if !stale_restore_execution_create(&row.lifecycle, row.state, row.create_age_expired) {
                if let Some(o) = obs.as_deref_mut() {
                    o.alive_observed = true;
                    o.persisted_state = Some(ReadinessPersistedState::from_row(&row));
                }
                return Ok(None);
            }
            self.get_pod_for_mode(
                &row.pod_name,
                mode,
                ResolutionGetKind::FreshConfirmation,
                "failed to verify stale creating restore pod",
                &mut obs,
            )
            .await?
        } else {
            let expected_uid = row.pod_uid.as_ref().map(PodUid::as_str);
            let coalesced = ResolutionGetKind::CoalescedFallback {
                expected_uid,
                policy,
            };
            let matches_row_ip =
                |pod: &SandboxPodView| ip_matches_expected(pod, row.pod_ip.as_deref());
            match mode {
                ReadinessLookupMode::TeardownSettled | ReadinessLookupMode::SettledOrGet { .. } => {
                    let deadline = mode.deadline_and_target();
                    let reflector_wait =
                        deadline.map_or(self.budgets.reflector_wait, |(deadline, _)| {
                            self.budgets
                                .reflector_wait
                                .min(deadline.saturating_duration_since(Instant::now()))
                        });
                    let (cached_pod, cached_awaited) = self
                        .read_cached_sandbox_pod_for_uid_with_await(
                            &row.pod_name,
                            expected_uid,
                            reflector_wait,
                            policy,
                        )
                        .await;
                    if let Some(pod) = cached_pod.filter(|p| matches_row_ip(p)) {
                        awaited_pod = cached_awaited;
                        PodGet::Observed(Some(pod))
                    } else if deadline.is_none() {
                        PodGet::Observed(
                            self.fetch_sandbox_pod_for_ip(
                                &row.pod_name,
                                "failed to query K8s pod",
                                expected_uid,
                                row.pod_ip.as_deref(),
                                policy,
                            )
                            .await?,
                        )
                    } else {
                        self.get_pod_for_mode(
                            &row.pod_name,
                            mode,
                            coalesced,
                            "failed to query K8s pod",
                            &mut obs,
                        )
                        .await?
                    }
                }
                ReadinessLookupMode::CachedPrecheck { target, .. } => {
                    let expected_uid = row.pod_uid.as_ref().map(PodUid::as_str);
                    if let Some(pod) = self.lookup_sandbox_pod(&row.pod_name).filter(|pod| {
                        expected_uid.is_some()
                            && pod.uid() == expected_uid
                            && !pod.is_deleting()
                            && matches_row_ip(pod)
                    }) {
                        if !target.names(&pod) {
                            return Ok(None);
                        }
                        let has_ip = current_pod_ip_with_source(
                            &pod,
                            row.pod_uid.as_ref(),
                            row.pod_ip.as_deref(),
                        )?
                        .is_some();
                        if has_ip
                            || terminal_pod_phase(&pod).is_some()
                            || (target.pod_uid.is_some()
                                && unbound_unschedulable_message(&pod).is_some())
                        {
                            awaited_pod = false;
                            PodGet::Observed(Some(pod))
                        } else {
                            return Ok(None);
                        }
                    } else if row.pod_ip.is_some() {
                        self.get_pod_for_mode(
                            &row.pod_name,
                            mode,
                            coalesced,
                            "failed to query K8s pod",
                            &mut obs,
                        )
                        .await?
                    } else {
                        return Ok(None);
                    }
                }
                ReadinessLookupMode::ImmediateGetFallback {
                    bypass_settled_cache,
                    skipped_cached,
                    target,
                    ..
                } => {
                    let expected_uid = row.pod_uid.as_ref().map(PodUid::as_str);
                    if !bypass_settled_cache
                        && self.pod_reflector_watch_healthy()
                        && !self.pod_events.is_closed()
                        && let Some(pod) = self.lookup_sandbox_pod(&row.pod_name)
                        && target.names(&pod)
                        && expected_uid.is_some_and(|uid| pod.uid() == Some(uid))
                        && !super::wait_ready::is_skipped_cached_pod(
                            skipped_cached,
                            &pod,
                            Instant::now(),
                        )
                        && !pod.is_deleting()
                        && matches_row_ip(&pod)
                        && pod_status_is_settled(&pod)
                    {
                        awaited_pod = false;
                        PodGet::Observed(Some(pod))
                    } else {
                        if bypass_settled_cache && let Some(o) = obs.as_deref_mut() {
                            o.expected_ip = None;
                        }
                        self.get_pod_for_mode(
                            &row.pod_name,
                            mode,
                            coalesced,
                            "failed to query K8s pod",
                            &mut obs,
                        )
                        .await?
                    }
                }
            }
        };

        let PodGet::Observed(pod) = pod else {
            if let Some(o) = obs {
                o.timed_out = true;
            }
            return Ok(None);
        };
        let pod = match pod {
            Some(pod) => pod,
            None => {
                if observe_in_flight_readiness_only {
                    if let Some(o) = obs.as_deref_mut() {
                        o.alive_observed = true;
                    }
                    return Ok(None);
                }
                // The filtered reflector store excludes terminal pods. During
                // suspend that creates a cache miss before a finalizer-blocked
                // Kubernetes object is actually absent, so a cache miss alone
                // must never authorize execution retirement.
                let PodGet::Observed(pod) = self
                    .get_pod_for_mode(
                        &row.pod_name,
                        mode,
                        ResolutionGetKind::FreshConfirmation,
                        "failed to verify missing Kubernetes sandbox pod",
                        &mut obs,
                    )
                    .await?
                else {
                    if let Some(o) = obs {
                        o.timed_out = true;
                    }
                    return Ok(None);
                };
                match pod {
                    Some(pod) => pod,
                    None => {
                        match self
                            .retire_authoritatively_missing_pod(sandbox_id, &row, None, is_teardown)
                            .await
                        {
                            Ok(()) => {}
                            Err(SubstrateError::LockContention { .. })
                                if mode.deadline_and_target().is_some() =>
                            {
                                if let Some(o) = obs.as_deref_mut() {
                                    o.timed_out = true;
                                    o.dispatched_get = true;
                                    o.dispatched_healthy_unseen = false;
                                }
                            }
                            Err(err) => return Err(err),
                        }
                        return Ok(None);
                    }
                }
            }
        };

        if let ReadinessLookupMode::CachedPrecheck { target, .. }
        | ReadinessLookupMode::ImmediateGetFallback { target, .. } = mode
            && !target.names(&pod)
        {
            return Ok(None);
        }
        if observe_in_flight_readiness_only
            && let Some(row_uid) = row.pod_uid.as_ref()
            && pod.uid() != Some(row_uid.as_str())
        {
            if let Some(o) = obs.as_deref_mut() {
                o.alive_observed = true;
            }
            return Ok(None);
        }

        let mut pod = if let Some(cached_phase) = terminal_pod_phase(&pod) {
            if observe_in_flight_readiness_only {
                if let Some(o) = obs.as_deref_mut() {
                    o.alive_observed = true;
                }
                return Ok(None);
            }
            awaited_pod = true;
            let term_key = super::wait_ready::pod_term_key(&pod);
            let PodGet::Observed(authoritative_pod) = self
                .get_pod_for_mode(
                    &row.pod_name,
                    mode,
                    ResolutionGetKind::FreshConfirmation,
                    "failed to verify terminal Kubernetes sandbox pod",
                    &mut obs,
                )
                .await?
            else {
                if let Some(o) = obs {
                    o.timed_out = true;
                }
                return Ok(None);
            };
            if let ReadinessLookupMode::CachedPrecheck { target, .. }
            | ReadinessLookupMode::ImmediateGetFallback { target, .. } = mode
                && authoritative_pod
                    .as_deref()
                    .is_some_and(|auth_pod| !target.names(auth_pod))
            {
                return Ok(None);
            }
            if let Some(phase) = terminal_cleanup_phase_after_uncached_check(
                cached_phase,
                authoritative_pod.as_deref(),
            ) {
                let publication_grace_remaining = authoritative_pod
                    .as_ref()
                    .filter(|_| phase == TerminalPodPhase::Succeeded)
                    .and_then(|pod| {
                        succeeded_pod_publication_grace_remaining(pod, jiff::Timestamp::now())
                    });
                if row.lifecycle == SandboxLifecycle::Suspending.as_str()
                    && publication_grace_remaining.is_some()
                {
                    tracing::info!(
                        sandbox_id = %sandbox_id,
                        pod_name = %row.pod_name,
                        generation = row.generation,
                        pod_uid = ?row.pod_uid,
                        lifecycle = %row.lifecycle,
                        grace_remaining_ms = publication_grace_remaining
                            .map(|remaining| remaining.as_millis()),
                        "deferring successful terminal pod cleanup while suspend publication may still arrive"
                    );
                    return Err(SubstrateError::suspend_in_flight(sandbox_id));
                }
                // A stopped or restoring sandbox's runtime-upgrade carrier pod
                // belongs to the start or restore settling its upgrade
                // (`settle_pod_runtime_upgrade`): the next start replaces a
                // terminal stopped carrier in `ensure_pod_exists`, and a restore
                // keeps and settles its restoring carrier. Deleting it and
                // retiring its execution here would hide the container's exit
                // and recorded pod UID from the settling activation and any
                // joined caller.
                if (normalize_lifecycle(&row.lifecycle) == "stopped"
                    || is_restoring_lifecycle(&row.lifecycle))
                    && authoritative_pod
                        .as_deref()
                        .unwrap_or(&pod)
                        .has_annotation(SandboxPodKey::RuntimeUpgradeOperationId)
                {
                    tracing::info!(
                        sandbox_id = %sandbox_id,
                        pod_name = %row.pod_name,
                        generation = row.generation,
                        cached_phase = %cached_phase,
                        phase = %phase,
                        "deferring terminal pod cleanup on stopped or restoring sandbox while its runtime upgrade may still settle"
                    );
                    return Ok(None);
                }
                tracing::info!(
                    sandbox_id = %sandbox_id,
                    pod_name = %row.pod_name,
                    cached_phase = %cached_phase,
                    phase = %phase,
                    cached_pod_ip = ?row.pod_ip,
                    "tracked Kubernetes sandbox pod is terminal after uncached verification; deleting it and clearing cached pod IP"
                );
                match self
                    .delete_terminal_pod_and_forget_missing_tracking(
                        sandbox_id,
                        &row,
                        authoritative_pod.as_deref(),
                        is_teardown,
                        mode.deadline_and_target().map(|(d, _)| d),
                    )
                    .await
                {
                    Ok(replaced) => {
                        if replaced
                            && uidless_wait_target
                            && let Some(o) = obs.as_deref_mut()
                        {
                            o.alive_observed = true;
                        }
                    }
                    Err(SubstrateError::LockContention { .. })
                        if mode.deadline_and_target().is_some() =>
                    {
                        if let Some(o) = obs.as_deref_mut() {
                            o.timed_out = true;
                            o.dispatched_get = true;
                            o.dispatched_healthy_unseen = false;
                        }
                    }
                    Err(err) => {
                        if let Some(o) = obs.as_deref_mut() {
                            o.cleanup_failed = true;
                        }
                        return Err(err);
                    }
                }
                return Ok(None);
            }
            tracing::info!(
                sandbox_id = %sandbox_id,
                pod_name = %row.pod_name,
                cached_phase = %cached_phase,
                cached_pod_ip = ?row.pod_ip,
                "cached Kubernetes sandbox pod was terminal but uncached pod is still active; keeping tracking"
            );
            if let Some(o) = obs.as_deref_mut() {
                o.checked_term = Some(term_key);
            }
            authoritative_pod.expect("non-terminal verification result requires an existing pod")
        } else {
            pod
        };

        let observed_tx = match mode {
            ReadinessLookupMode::ImmediateGetFallback { observed, .. } => Some(observed),
            _ => None,
        };
        let clear_observed = || {
            if let Some(tx) = observed_tx {
                tx.send_replace(None);
            }
        };
        let teardown_contention = || SubstrateError::LockContention {
            message: "sandbox execution changed concurrently during teardown pod lookup".into(),
        };
        let same_live_execution = |cur: &ActiveExecutionStatusRow| {
            cur.generation == row.generation
                && !is_suspended_lifecycle(&cur.lifecycle)
                && !cur.records_stopped_runtime_upgrade
                && (row.state == ActiveExecutionState::RecoveryFailed
                    || cur.state != ActiveExecutionState::RecoveryFailed)
        };
        if pod.is_deleting() && (!is_teardown || pod.uid().is_none()) {
            if !is_teardown
                && uidless_wait_target
                && let Some(o) = obs
            {
                o.alive_observed = true;
            }
            clear_observed();
            return Ok(None);
        }
        if let Some(message) = unbound_unschedulable_message(&pod) {
            let target = mode.deadline_and_target().and_then(|(_, t)| t);
            let st = self.store.active_execution_status(sandbox_id).await?;
            let Some(current) = st.filter(same_live_execution) else {
                clear_observed();
                return if is_teardown {
                    Err(teardown_contention())
                } else {
                    Ok(None)
                };
            };
            let cur_uid = current.pod_uid.as_ref().map(PodUid::as_str);
            let uid_mismatch = target
                .and_then(|t| t.pod_uid)
                .is_some_and(|u| pod.uid() != Some(u) || cur_uid.is_some_and(|c| c != u));
            let creating_adoptable = cur_uid.is_none()
                && current.state == ActiveExecutionState::Creating
                && current.updated_at == row.updated_at
                && row.pod_uid.is_none()
                && pod.uid().is_some();
            if uid_mismatch || (cur_uid != pod.uid() && !creating_adoptable) {
                if is_teardown {
                    return Err(teardown_contention());
                }
                if let Some(o) = obs {
                    o.alive_observed = true;
                }
                clear_observed();
                return Ok(None);
            }
            let message = format!("sandbox pod is unschedulable: {message}");
            return Err(SubstrateError::Unschedulable { message });
        }

        let mut current_node_name = assigned_pod_node_name(&pod).map(str::to_owned);
        let row_state = ReadinessPersistedState::from_row;
        let mut confirmed_state = row_state(&row);

        let pod_uid = pod.uid().map(str::to_owned);
        let resolve_for = |p: &SandboxPodView, r: &ActiveExecutionStatusRow| {
            current_pod_ip_with_source(p, r.pod_uid.as_ref(), r.pod_ip.as_deref())
        };
        let resolved;
        type ResolvedIp = Option<(PodIp, PodIpSource)>;
        type PersistRowOut =
            Result<(bool, bool, bool, ReadinessPersistedState, ResolvedIp), SubstrateError>;
        let persist_for_row =
            async |p: &SandboxPodView, r: &ActiveExecutionStatusRow| -> PersistRowOut {
                let p_uid = p.uid();
                let p_node = assigned_pod_node_name(p);
                let res = resolve_for(p, r)?;
                let ip_s = res.map(|(ip, _)| ip.to_string());
                let (mut st, r_uid) = (row_state(r), r.pod_uid.as_ref().map(PodUid::as_str));
                let in_creating =
                    observe_in_flight_readiness_only && r.state == ActiveExecutionState::Creating;
                let do_meta = if in_creating {
                    ip_s.is_some()
                } else {
                    r_uid != p_uid || r.pod_ip.as_deref() != ip_s.as_deref()
                };
                let do_place = st.3
                    && p_node.is_some_and(|n| {
                        let wid = space_k8s_node_id(n, SpaceNodeRole::Worker.as_str());
                        let wait_unplaced =
                            mode.deadline_and_target().is_some() && st.0.as_deref() != Some(n);
                        r.k8s_node_name.as_deref() != Some(n)
                            || r.current_node_id.is_some_and(|id| id != wid)
                            || wait_unplaced
                    });
                if !do_meta && !do_place {
                    return Ok((true, false, false, st, res));
                }
                st.2 = None;
                let (retry, fence) = (PlacementRetryDisposition::RetryConverges, r.pod_fence());
                let (ok, placed, rejected) = if do_meta {
                    let (gf, pi, pr) = (
                        (r.generation, fence),
                        (p, ip_s.as_deref()),
                        (do_place, retry),
                    );
                    let (out, rejected) = self
                        .remember_fenced_pod_metadata(sandbox_id, gf, pi, pr)
                        .await?;
                    (out.is_some(), matches!(out, Some((_, Some(_)))), rejected)
                } else {
                    let exp = ExpectedExecutionPod(r.generation, fence, p_uid);
                    let out = self
                        .remember_fenced_pod_node_placement(sandbox_id, p, Some(exp), retry)
                        .await?;
                    (out.is_some(), out.is_some(), false)
                };
                if ok {
                    st.1 = p_uid.map(str::to_owned);
                    if rejected {
                        st.3 = false;
                    }
                }
                if placed {
                    st.0 = p_node.map(str::to_owned);
                }
                Ok((ok, do_meta, true, st, res))
            };
        let target_pod_uid = mode.deadline_and_target().and_then(|(_, t)| t?.pod_uid);
        let note_live_obs = |obs: Option<&mut ReadinessResolveObs>,
                             cur: Option<&ActiveExecutionStatusRow>| {
            if let (Some(o), Some(c)) = (obs, cur) {
                let cur_st = row_state(c);
                let target_ok = target_pod_uid.is_none_or(|u| cur_st.1.as_deref() == Some(u));
                if cur_st.3 && target_ok {
                    (o.alive_observed, o.persisted_state) = (true, Some(cur_st));
                }
            }
        };
        let (mut wrote_metadata, mut latest_live) = (false, None);
        let load_live = async || {
            let cur = self.store.active_execution_status(sandbox_id).await?;
            Ok::<_, SubstrateError>(cur.filter(same_live_execution))
        };
        if is_teardown {
            let Some(cur) = load_live().await? else {
                clear_observed();
                return Err(teardown_contention());
            };
            let cur_uid = cur.pod_uid.as_ref().map(PodUid::as_str);
            if pod.is_deleting() && cur_uid.is_some_and(|u| Some(u) != pod.uid()) {
                clear_observed();
                return if cur.pod_uid == row.pod_uid {
                    Ok(None)
                } else {
                    Err(teardown_contention())
                };
            }
            if cur.pod_uid != row.pod_uid && cur_uid != pod.uid() {
                clear_observed();
                return Err(teardown_contention());
            }
            let pod_ip_s = assigned_pod_ip(&pod)?.map(|ip| ip.to_string());
            if pod.uid().is_some()
                && cur_uid == pod.uid()
                && pod_ip_s.is_some()
                && cur.pod_ip.is_some()
                && cur.pod_ip != pod_ip_s
            {
                clear_observed();
                return Err(teardown_contention());
            }
            resolved = resolve_for(&pod, &cur)?;
            confirmed_state = row_state(&cur);
            latest_live = Some(cur);
        } else if !pod.is_deleting() {
            let (mut persisted, mut w_meta, mut did_write, mut st, mut res) =
                persist_for_row(&pod, &row)
                    .await
                    .inspect_err(|_| clear_observed())?;
            if !persisted {
                latest_live = load_live().await?;
                if let Some(cur) = latest_live.as_ref() {
                    let cur_uid = cur.pod_uid.as_ref().map(PodUid::as_str);
                    let same_uid = pod_uid.is_some() && cur_uid == pod_uid.as_deref();
                    let fresh_creating = !same_uid
                        && cur_uid.is_none()
                        && cur.state == ActiveExecutionState::Creating;
                    let pod_ip_s = assigned_pod_ip(&pod)?.map(|ip| ip.to_string());
                    let route_changed = cur.pod_uid != row.pod_uid
                        || cur.pod_ip != row.pod_ip
                        || (!awaited_pod && cur.pod_ip.is_some() && cur.pod_ip != pod_ip_s);
                    let can_retry = if same_uid && !route_changed {
                        true
                    } else if same_uid || fresh_creating {
                        match self
                            .confirm_live_pod_for_mode(
                                &cur.pod_name,
                                pod_uid.as_deref(),
                                mode,
                                &mut obs,
                            )
                            .await
                            .inspect_err(|_| clear_observed())?
                        {
                            Some(Some(fp)) => {
                                current_node_name = assigned_pod_node_name(&fp).map(str::to_owned);
                                pod = fp;
                                true
                            }
                            Some(None) => {
                                clear_observed();
                                note_live_obs(obs, latest_live.as_ref());
                                return Ok(None);
                            }
                            None => {
                                if let Some(o) = obs {
                                    o.timed_out = true;
                                }
                                return Ok(None);
                            }
                        }
                    } else {
                        false
                    };
                    if can_retry {
                        (persisted, w_meta, did_write, st, res) = persist_for_row(&pod, cur)
                            .await
                            .inspect_err(|_| clear_observed())?;
                    }
                }
            }
            if !persisted {
                clear_observed();
                note_live_obs(obs, latest_live.as_ref());
                tracing::warn!(%sandbox_id, generation = row.generation, "pod metadata or placement write no-oped");
                return Ok(None);
            }
            let need_node = mode.deadline_and_target().is_none()
                && res.is_none()
                && current_node_name.is_some();
            let need_reload = (awaited_pod && !did_write && res.is_some())
                || need_node
                || pod.has_annotation(SandboxPodKey::RuntimeUpgradeOperationId);
            if latest_live.is_none() && (awaited_pod || did_write) && need_reload {
                latest_live = load_live().await?;
                let cur_ok = latest_live.as_ref().filter(|c| {
                    let cur_uid = c.pod_uid.as_ref().map(PodUid::as_str);
                    let uid_ok = cur_uid == pod_uid.as_deref()
                        || (cur_uid.is_none() && row.pod_uid.is_none());
                    let in_flight_blocked = execution_pod_lookup_in_flight(c.state)
                        && !observe_in_flight_readiness_only
                        && !stale_restore_execution_create(
                            &c.lifecycle,
                            c.state,
                            c.create_age_expired,
                        );
                    uid_ok && !in_flight_blocked
                });
                let Some(cur) = cur_ok else {
                    clear_observed();
                    note_live_obs(obs, latest_live.as_ref());
                    return Ok(None);
                };
                let mut next_res = resolve_for(&pod, cur)?;
                if let (Some(rec_ip), Some((ip, _))) = (cur.pod_ip.as_deref(), next_res)
                    && ip.to_string() != rec_ip
                {
                    let conf = self
                        .confirm_live_pod_for_mode(
                            &cur.pod_name,
                            pod_uid.as_deref(),
                            mode,
                            &mut obs,
                        )
                        .await
                        .inspect_err(|_| clear_observed())?;
                    let Some(fp_opt) = conf else {
                        if let Some(o) = obs {
                            o.timed_out = true;
                        }
                        return Ok(None);
                    };
                    let matched = match fp_opt {
                        Some(fp) => resolve_for(&fp, cur)?
                            .filter(|(fip, _)| fip.to_string() == rec_ip)
                            .map(|r| (fp, r)),
                        None => None,
                    };
                    let Some((fp, fp_res)) = matched else {
                        clear_observed();
                        note_live_obs(obs, latest_live.as_ref());
                        return Ok(None);
                    };
                    (current_node_name, pod, next_res) = (
                        assigned_pod_node_name(&fp).map(str::to_owned),
                        fp,
                        Some(fp_res),
                    );
                }
                (st, res) = (row_state(cur), next_res);
            }
            (wrote_metadata, confirmed_state, resolved) = (w_meta, st, res);
        } else {
            resolved = resolve_for(&pod, &row)?;
        }
        let pod_client = pod.client_id();
        if let Some(o) = obs {
            o.alive_observed = true;
            o.resource_version = pod.resource_version().and_then(|rv| rv.parse().ok());
            o.persisted_state = Some(confirmed_state);
        }
        if let (Some(tx), true) = (observed_tx, current_node_name.is_some()) {
            tx.send_replace(Some((*pod).clone()));
        }
        let attr_row = latest_live.as_ref().unwrap_or(&row);
        if !is_teardown
            && !wrote_metadata
            && self.k8s.activation_client_attribution.is_enabled()
            && let Some(pod_uid) = pod_uid.as_deref()
            && crate::store::attribution_update(
                &attr_row.lifecycle,
                Some(pod_uid),
                Some(pod_uid),
                pod_client.as_ref(),
                attr_row.activating_client_id.as_ref(),
            )
            .is_some()
        {
            // The pod is the one the row tracks, and only the record lags its
            // label: repair the record alone, leaving the row's state as it is.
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
                    "failed to repair the sandbox's activating client after pod lookup"
                );
            }
        }

        let unsettled_stopped_upgrade = normalize_lifecycle(&attr_row.lifecycle) == "stopped"
            && pod.has_annotation(SandboxPodKey::RuntimeUpgradeOperationId);
        Ok(resolved.map(|(ip, source)| ResolvedPodInstance {
            ip,
            source,
            pod_uid: pod_uid.as_deref().and_then(|uid| PodUid::parse(uid).ok()),
            node_name: current_node_name.or_else(|| attr_row.k8s_node_name.clone()),
            generation: attr_row.generation,
            sandbox_restoring: is_restoring_lifecycle(&attr_row.lifecycle),
            unsettled_stopped_upgrade,
        }))
    }
}

#[cfg(test)]
mod tests;
