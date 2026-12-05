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
}

#[derive(Clone, Copy)]
enum ReadinessLookupMode<'a> {
    TeardownSettled,
    SettledOrGet {
        deadline: Option<(Instant, Option<&'a PodProxyWaitTarget<'a>>)>,
    },
    CachedPrecheck {
        deadline: Instant,
        target: &'a PodProxyWaitTarget<'a>,
    },
    ImmediateGetFallback {
        deadline: Instant,
        bypass_settled_cache: bool,
        for_terminal_or_absent: bool,
        skipped_cached: Option<&'a (super::wait_ready::Ver, Instant)>,
        permit: &'a ReadinessFallbackPermit,
        target: &'a PodProxyWaitTarget<'a>,
        observed: &'a tokio::sync::watch::Sender<Option<SandboxPodView>>,
    },
}

impl<'a> ReadinessLookupMode<'a> {
    fn deadline_and_target(self) -> Option<(Instant, Option<&'a PodProxyWaitTarget<'a>>)> {
        match self {
            Self::TeardownSettled => None,
            Self::SettledOrGet { deadline } => deadline,
            Self::CachedPrecheck { deadline, target }
            | Self::ImmediateGetFallback {
                deadline, target, ..
            } => Some((deadline, Some(target))),
        }
    }

    fn held_permit(self) -> Option<&'a ReadinessFallbackPermit> {
        match self {
            Self::ImmediateGetFallback { permit, .. } => Some(permit),
            Self::TeardownSettled | Self::SettledOrGet { .. } | Self::CachedPrecheck { .. } => None,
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

type OptS = Option<String>;
type SubRes<T> = Result<T, SubstrateError>;
type GenKey = (SandboxId, i64);
type NodeDetails<'a> = (&'a str, String, NodeId, String, Option<Ec2InstanceId>);
type ExecSnap = (OptS, time::OffsetDateTime, OptS, OptS);
type Str2<'a> = (Option<&'a str>, Option<&'a str>);
type Disp = PlacementRetryDisposition;
type IpFetch<'a> = ((&'a str, &'a str), Str2<'a>, CacheTrustPolicy);
type RemFence<'a> = (SandboxId, (i64, ExpectedPodFence<'a>));
type PodIpRef<'a> = (&'a SandboxPodView, Option<&'a str>);
type RemMeta<'a> = (RemFence<'a>, PodIpRef<'a>, (bool, Disp));
type ConvMeta<'a> = (SandboxId, (i64, ExpectedPodFence<'a>), &'a SandboxPodView);
use super::super::store::{ExecExp, ExpectedPodFence, PlaceOut};
fn ip_ok(p: &SandboxPodView, exp: Option<&str>) -> bool {
    let ip = assigned_pod_ip(p).ok().flatten();
    ip.zip(exp).is_none_or(|(a, b)| a.to_string() == b)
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
        let coalesced = self
            .fetch_sandbox_pod_coalesced(pod_name, error_context)
            .await?;
        let uid_mismatch = match &coalesced {
            CoalescedPodGet::Owned(Some(pod)) | CoalescedPodGet::Joined(Some(pod)) => {
                expected_uid.is_some_and(|expected| pod.uid() != Some(expected))
            }
            _ => false,
        };
        let joined_unsettled = matches!(
            &coalesced,
            CoalescedPodGet::Joined(Some(pod))
                if policy == CacheTrustPolicy::SettledOnly
                    && settled_only_join_needs_recheck(pod)
        );
        if uid_mismatch || joined_unsettled {
            return self
                .fetch_sandbox_pod_fresh_bounded(pod_name, error_context)
                .await;
        }
        Ok(coalesced.into_pod())
    }

    async fn fetch_pod_ip(&self, a: IpFetch<'_>) -> SubRes<Option<Arc<SandboxPodView>>> {
        use CacheTrustPolicy::SettledOnly;
        use CoalescedPodGet::{Joined, Owned};
        let (((name, ctx), (uid, rec_ip), pol), re) = (a, settled_only_join_needs_recheck);
        let c = self.fetch_sandbox_pod_coalesced(name, ctx).await?;
        let ip_s = |p: &SandboxPodView| assigned_pod_ip(p).ok().flatten().map(|x| x.to_string());
        let u_bad = |p: &SandboxPodView| uid.is_some_and(|u| p.uid() != Some(u));
        let r_bad = |p: &_| rec_ip.is_some_and(|r| ip_s(p).as_deref() != Some(r));
        let j_bad = |p: &_| u_bad(p) || r_bad(p) || (pol == SettledOnly && re(p));
        match &c {
            Owned(Some(p)) if u_bad(p) => self.fetch_sandbox_pod_fresh_bounded(name, ctx).await,
            Joined(Some(p)) if j_bad(p) => self.fetch_sandbox_pod_fresh_bounded(name, ctx).await,
            _ => Ok(c.into_pod()),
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
        };
        self.get_pod_for_mode(pod_name, mode, kind, error_context, &mut None)
            .await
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
        let exp_ip = obs.as_deref().and_then(|o| o.expected_ip.clone());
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
                .filter(|p| target.is_some_and(|t| t.names(p)) && ip_ok(p, exp_ip.as_deref()));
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
                        let raw_cached = self
                            .lookup_sandbox_pod(pod_name)
                            .filter(|p| target.names(p) && ip_ok(p, exp_ip.as_deref()));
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
                            .filter(|p| !super::wait_ready::is_skipped_opt(skipped, p, now));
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

    pub(in super::super) async fn live_exec_snap(
        &self,
        (id, g): GenKey,
    ) -> SubRes<Option<ExecSnap>> {
        use ActiveExecutionState::RecoveryFailed as Rf;
        let ok =
            |r: &ActiveExecutionStatusRow| !is_suspended_lifecycle(&r.lifecycle) && r.state != Rf;
        let r = self.store.active_execution_status(id).await?;
        let r = r.filter(|r| r.generation == g && ok(r));
        let u = |r: &ActiveExecutionStatusRow| r.pod_uid.as_ref().map(|x| x.as_str().into());
        Ok(r.map(|r| (u(&r), r.updated_at, r.placed_worker_node(), r.pod_ip)))
    }

    /// `retry` states what the calling operation's retry would do; see
    /// [`PlacementRetryDisposition`]. It is a parameter because this helper
    /// serves both `create` (whose retry mints a new sandbox) and
    /// `start`/`wake`/`access` (whose retry converges).
    ///
    /// Two call sites pass a constant that is not their operation's:
    /// `resolve_pod_ip` and `wait_ready`'s `reflect_until_pod_ip_assigned` are
    /// each reached from create readiness *and* from wake/access/delete, and
    /// both pass `RetryDuplicatesExecution`. That is the safe direction — it
    /// costs a converging caller a 500 where a 503 would have done, rather
    /// than risking a duplicate sandbox — but it does mean contention on those
    /// two paths is not retryable even for operations that converge. Relaxing
    /// either one requires threading the disposition down through it, not
    /// flipping the constant.
    pub(crate) async fn remember_pod_node_placement(
        &self,
        sandbox_id: SandboxId,
        pod: &SandboxPodView,
        retry: PlacementRetryDisposition,
    ) -> Result<Option<NodeId>, SubstrateError> {
        self.rem_exec_place(sandbox_id, pod, None, retry).await
    }

    async fn resolve_pod_node_details<'a>(
        &self,
        pod: &'a SandboxPodView,
        enabled: bool,
    ) -> Result<Option<NodeDetails<'a>>, SubstrateError> {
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
                    other => SubstrateError::Failed {
                        message: format!("failed to query Kubernetes node {node_name}: {other}"),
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
        Ok(Some((node_name, node_uid, node_id, address, instance_id)))
    }
    fn to_pod_placement<'a>(sandbox_id: SandboxId, d: &'a NodeDetails<'a>) -> PodNodePlacement<'a> {
        PodNodePlacement {
            sandbox_id,
            node_name: d.0,
            node_uid: &d.1,
            node_id: d.2,
            role: SpaceNodeRole::Worker,
            address: Some(&d.3),
            instance_id: d.4.as_ref(),
        }
    }
    pub(in super::super) async fn rem_exec_place(
        &self,
        id: SandboxId,
        pod: &SandboxPodView,
        exp: Option<ExecExp<'_>>,
        retry: Disp,
    ) -> SubRes<Option<NodeId>> {
        let Some(r) = self.resolve_pod_node_details(pod, true).await? else {
            return Ok(None);
        };
        let p = (Self::to_pod_placement(id, &r), exp, retry);
        Ok((self.store.persist_exec_place(p).await? || exp.is_none()).then_some(r.2))
    }
    pub(in super::super) async fn rem_pod_meta(&self, a: RemMeta<'_>) -> SubRes<PlaceOut> {
        let ((id, exp), (pod, ip), (wp, retry)) = a;
        let d = self.resolve_pod_node_details(pod, wp).await?;
        let p = d.as_ref().map(|d| Self::to_pod_placement(id, d));
        let c = pod.client_id();
        let m = (pod.uid(), ip, assigned_pod_node_name(pod), c.as_ref());
        self.store.persist_pod_meta((id, exp, m, (p, retry))).await
    }
    pub(in super::super) async fn rem_conv_meta(&self, (id, f, pod): ConvMeta<'_>) -> SubRes<bool> {
        let ip = assigned_pod_ip(pod)?.map(|x| x.to_string());
        let d = (assigned_pod_node_name(pod).is_some(), Disp::RetryConverges);
        let m = self.rem_pod_meta(((id, f), (pod, ip.as_deref()), d));
        Ok(m.await?.is_some())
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
        // `join_restore_before_dial`.
        if is_suspended_lifecycle(&row.lifecycle)
            || is_restoring_lifecycle(&row.lifecycle)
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
        let mode = ReadinessLookupMode::SettledOrGet { deadline: None };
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
            Option<&(super::wait_ready::Ver, Instant)>,
        ),
        permit: &ReadinessFallbackPermit,
        observed: &tokio::sync::watch::Sender<Option<SandboxPodView>>,
        (fallback_since, unseen_dispatched): (&mut Option<Instant>, &mut bool),
    ) -> Result<ReadinessFallback, (SubstrateError, bool)> {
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
        Ok(if obs.deferred_in_grace {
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
        })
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
            ReadinessLookupMode::SettledOrGet { deadline: None },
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
        if is_suspended_lifecycle(&row.lifecycle) {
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

        let pod = if execution_pod_lookup_in_flight(row.state) && !observe_in_flight_readiness_only
        {
            if !stale_restore_execution_create(&row.lifecycle, row.state, row.create_age_expired) {
                if let Some(o) = obs.as_deref_mut() {
                    o.alive_observed = true;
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
            let ok_ip = |p: &_| ip_ok(p, row.pod_ip.as_deref());
            match mode {
                ReadinessLookupMode::TeardownSettled | ReadinessLookupMode::SettledOrGet { .. } => {
                    let deadline = mode.deadline_and_target();
                    let reflector_wait =
                        deadline.map_or(self.budgets.reflector_wait, |(deadline, _)| {
                            self.budgets
                                .reflector_wait
                                .min(deadline.saturating_duration_since(Instant::now()))
                        });
                    if let Some(pod) = self
                        .read_cached_sandbox_pod_for_uid(
                            &row.pod_name,
                            expected_uid,
                            reflector_wait,
                            policy,
                        )
                        .await
                        .filter(|p| ok_ip(p))
                    {
                        PodGet::Observed(Some(pod))
                    } else if deadline.is_none() {
                        let f = (expected_uid, row.pod_ip.as_deref());
                        let k = (&row.pod_name as &str, "failed to query K8s pod");
                        let r = self.fetch_pod_ip((k, f, policy));
                        PodGet::Observed(r.await?)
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
                    let eu = row.pod_uid.as_ref().map(PodUid::as_str);
                    let ok = |p: &Arc<SandboxPodView>| {
                        eu.is_some() && p.uid() == eu && !p.is_deleting() && ok_ip(p)
                    };
                    if let Some(pod) = self.lookup_sandbox_pod(&row.pod_name).filter(ok) {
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
                        && !super::wait_ready::is_skipped_opt(skipped_cached, &pod, Instant::now())
                        && !pod.is_deleting()
                        && ok_ip(&pod)
                        && pod_status_is_settled(&pod)
                    {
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
                        if row.state == ActiveExecutionState::RecoveryFailed {
                            match self
                                .store
                                .converge_failed_recovery_after_pod_absence_if_generation(
                                    sandbox_id,
                                    row.generation,
                                    row.pod_uid.as_ref().map(PodUid::as_str),
                                    row.pod_ip.as_deref(),
                                    row.k8s_node_name.as_deref(),
                                )
                                .await?
                            {
                                FailedRecoveryPodAbsenceOutcome::NotMatched => {}
                                FailedRecoveryPodAbsenceOutcome::ClaimPreserved => tracing::debug!(
                                    sandbox_id = %sandbox_id,
                                    generation = row.generation,
                                    pod_name = %row.pod_name,
                                    "failed recovery pod is absent; clearing cached route and preserving execution claim"
                                ),
                                FailedRecoveryPodAbsenceOutcome::ConvergedSuspended => {
                                    tracing::info!(
                                        sandbox_id = %sandbox_id,
                                        generation = row.generation,
                                        pod_name = %row.pod_name,
                                        "failed recovery pod is absent; converged current durable snapshot to suspended"
                                    )
                                }
                            }
                            return Ok(None);
                        }
                        if row.lifecycle == SandboxLifecycle::Suspending.as_str()
                            && let Some(pod_uid) = row.pod_uid.as_ref()
                            && self
                                .store
                                .finalize_missing_suspending_pod_with_current_snapshot(
                                    sandbox_id,
                                    row.generation,
                                    pod_uid.as_str(),
                                )
                                .await?
                        {
                            tracing::info!(
                                sandbox_id = %sandbox_id,
                                generation = row.generation,
                                pod_name = %row.pod_name,
                                "finalized suspended sandbox after its pod disappeared with a current durable snapshot"
                            );
                            return Ok(None);
                        }
                        // A drain-held cleanup clears nothing and logs that itself.
                        match self
                            .store
                            .forget_missing_pod_tracking_if_unchanged(
                                sandbox_id,
                                &row,
                                row.pod_uid.as_ref().map(PodUid::as_str),
                            )
                            .await?
                        {
                            PodTrackingCleanup::ExecutionChanged => {
                                return Err(SubstrateError::LockContention {
                                    message: "sandbox execution changed concurrently during missing-pod cleanup"
                                        .to_string(),
                                });
                            }
                            PodTrackingCleanup::Deferred(PodTeardownOwner::NodeDrain(_)) => {}
                            PodTrackingCleanup::Retired
                            | PodTrackingCleanup::Unmatched
                            | PodTrackingCleanup::Deferred(PodTeardownOwner::Suspend) => {
                                tracing::warn!(
                                    sandbox_id = %sandbox_id,
                                    pod_name = %row.pod_name,
                                    cached_pod_ip = ?row.pod_ip,
                                    "tracked Kubernetes sandbox pod is authoritatively absent; clearing cached pod IP"
                                );
                            }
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

        let pod = if let Some(cached_phase) = terminal_pod_phase(&pod) {
            if observe_in_flight_readiness_only {
                if let Some(o) = obs.as_deref_mut() {
                    o.alive_observed = true;
                }
                return Ok(None);
            }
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
                self.delete_pod_and_forget_tracking(
                    sandbox_id,
                    &row.pod_name,
                    row.generation,
                    PodTrackingCleanupCause::MissingPodObservation,
                )
                .await
                .inspect_err(|_| {
                    if let Some(o) = obs.as_deref_mut() {
                        o.cleanup_failed = true;
                    }
                })?;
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

        let obs_tx = match mode {
            ReadinessLookupMode::ImmediateGetFallback { observed, .. } => Some(observed),
            _ => None,
        };
        let warn = |w: &str| tracing::warn!(%sandbox_id, "{w} no-oped");
        let clr = || _ = obs_tx.map(|o| o.send_replace(None));
        let bail_noop = |w: Option<&str>| (clr(), w.map(warn), None).2;
        if self
            .store
            .is_revoked_pod(sandbox_id, row.generation, pod.uid())
        {
            if let Some(o) = obs {
                o.alive_observed = true;
            }
            return Ok(bail_noop(None));
        }
        let same_u = row
            .pod_uid
            .as_ref()
            .is_some_and(|u| Some(u.as_str()) == pod.uid());
        if pod.is_deleting() && !(matches!(mode, ReadinessLookupMode::TeardownSettled) && same_u) {
            return Ok(bail_noop(None));
        }
        if let Some(message) = unbound_unschedulable_message(&pod) {
            if let Some((_, target)) = mode.deadline_and_target() {
                let ok_c = |c: &ActiveExecutionStatusRow| {
                    c.generation == row.generation
                        && !is_suspended_lifecycle(&c.lifecycle)
                        && c.state != ActiveExecutionState::RecoveryFailed
                };
                let Some(cur) = self
                    .store
                    .active_execution_status(sandbox_id)
                    .await?
                    .filter(ok_c)
                else {
                    return Ok(bail_noop(None));
                };
                let cu = cur.pod_uid.as_ref().map(PodUid::as_str);
                let pu = row.pod_uid.as_ref().map(PodUid::as_str);
                let t_u = target.and_then(|t| t.pod_uid);
                let t_bad = t_u.is_some_and(|u| pod.uid() != Some(u) || cu.is_some_and(|c| c != u));
                let chg = (cu, cur.updated_at) != (pu, row.updated_at);
                let moved = cu != pod.uid() && (pu == pod.uid() || chg);
                let rev = self
                    .store
                    .is_revoked_pod(sandbox_id, row.generation, pod.uid());
                if rev || t_bad || moved {
                    if let Some(o) = obs {
                        o.alive_observed = true;
                    }
                    return Ok(bail_noop(None));
                }
            }
            return Err(SubstrateError::Unschedulable {
                message: format!("sandbox pod is unschedulable: {message}"),
            });
        }
        let pod_fence = row.pod_fence();
        let current_node_name = assigned_pod_node_name(&pod).map(str::to_owned);

        if let Some(o) = obs {
            o.alive_observed = true;
            o.resource_version = pod.resource_version().and_then(|rv| rv.parse().ok());
        }
        let pod_uid = pod.uid().map(str::to_owned);
        let resolved =
            current_pod_ip_with_source(&pod, row.pod_uid.as_ref(), row.pod_ip.as_deref())?;
        let pod_ip = resolved.map(|(ip, _)| ip);
        let pod_ip_string = pod_ip.map(|ip| ip.to_string());
        let pod_client = pod.client_id();
        let should_persist_metadata =
            if observe_in_flight_readiness_only && row.state == ActiveExecutionState::Creating {
                pod_ip_string.is_some()
            } else {
                row.pod_uid.as_ref().map(PodUid::as_str) != pod_uid.as_deref()
                    || row.pod_ip.as_deref() != pod_ip_string.as_deref()
            };
        let wp = current_node_name.is_some()
            && (row.k8s_node_name.as_deref() != current_node_name.as_deref()
                || ((row.current_node_id.is_some() || mode.deadline_and_target().is_some())
                    && row.placed_worker_node().as_deref() != current_node_name.as_deref()));
        let disp = PlacementRetryDisposition::RetryDuplicatesExecution;
        if should_persist_metadata || wp {
            let (f, ip) = ((row.generation, pod_fence), pod_ip_string.as_deref());
            let ok = if should_persist_metadata {
                self.rem_pod_meta(((sandbox_id, f), (&*pod, ip), (wp, disp)))
                    .await
                    .map(|o| o.is_some())
            } else {
                self.rem_exec_place(sandbox_id, &pod, Some((f.0, f.1, pod.uid())), disp)
                    .await
                    .map(|o| o.is_some())
            };
            if !ok.inspect_err(|_| _ = bail_noop(None))? {
                return Ok(bail_noop(Some("pod metadata/placement")));
            }
        }
        if let (Some(o), true) = (obs_tx, current_node_name.is_some()) {
            o.send_replace(Some((*pod).clone()));
        }
        if !should_persist_metadata
            && self.k8s.activation_client_attribution.is_enabled()
            && let Some(pod_uid) = pod_uid.as_deref()
            && crate::store::attribution_update(
                &row.lifecycle,
                Some(pod_uid),
                Some(pod_uid),
                pod_client.as_ref(),
                row.activating_client_id.as_ref(),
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

        let unsettled_stopped_upgrade = normalize_lifecycle(&row.lifecycle) == "stopped"
            && pod.has_annotation(SandboxPodKey::RuntimeUpgradeOperationId);
        Ok(resolved.map(|(ip, source)| ResolvedPodInstance {
            ip,
            source,
            pod_uid: pod_uid.as_deref().and_then(|uid| PodUid::parse(uid).ok()),
            generation: row.generation,
            sandbox_restoring: is_restoring_lifecycle(&row.lifecycle),
            unsettled_stopped_upgrade,
        }))
    }
}

#[cfg(test)]
mod tests;
