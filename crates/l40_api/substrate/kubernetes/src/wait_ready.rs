mod confirm;
mod connected_command_ready;
mod fallback_gate;
mod proxy_reresolve;
#[cfg(test)]
pub(crate) mod tests;

pub(crate) use confirm::{DeferredPodMetadata, should_defer_pre_probe_metadata};
pub(super) use connected_command_ready::CommandReadyPod;
#[cfg(test)]
pub(super) use connected_command_ready::ConnectedCommandReadiness;
pub(crate) use fallback_gate::{ReadinessFallbackGate, ReadinessFallbackPermit};

use super::pod_ops::{
    LiveExecutionSnapshot, ReadinessFallback, ReadinessPersistedState, ResolutionGetKind,
};
use super::store::{ExpectedExecutionPod, ExpectedPodFence, PlacementRetryDisposition};
use super::support::*;
use super::*;
use proxy_reresolve::PostIpProxyState;
pub(crate) use proxy_reresolve::{PreIpHandoff, TermKey, pod_term_key};

const LOG_TARGET: &str = module_path!();

type BoxedReadinessFuture<'a, T> =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<T, SubstrateError>> + Send + 'a>>;

pub(crate) fn cached_settles_pre_ip(pod: &SandboxPodView, alive_ok: bool) -> bool {
    let has_ip = assigned_pod_ip(pod).ok().flatten().is_some();
    !is_terminal_or_deleting(pod)
        && (has_ip || alive_ok || unbound_unschedulable_message(pod).is_some())
}

enum PodEventWake {
    Signal,
    TimedOut,
    Closed,
}

#[derive(Debug)]
pub(crate) enum PodGet<T = std::sync::Arc<SandboxPodView>> {
    Observed(Option<T>),
    TimedOut,
}

/// Whether a readiness wait detects Kueue GPU admission timeouts for an owned
/// pod. Only the owned create path (with a pinned pod UID) enables detection;
/// wake and joined-create waits are observe-only. The wait itself never
/// deletes the pod — owned create retires the execution record first and only
/// then issues the UID + `resourceVersion`-fenced delete.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) enum KueueAdmissionTimeoutAction {
    #[default]
    ObserveOnly,
    DetectOwnedPod,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct KueueAdmissionTimeout {
    pub(super) pod_uid: PodUid,
    pub(super) resource_version: PodResourceVersion,
    pub(super) timeout: Duration,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum ReflectPodIpOutcome {
    Assigned((PodIp, PodIpSource), &'static str),
    TimedOut,
    KueueAdmissionTimedOut(KueueAdmissionTimeout),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum PodIpWaitOutcome {
    Assigned(PodIp, PodIpSource),
    TimedOut,
    KueueAdmissionTimedOut(KueueAdmissionTimeout),
}

pub(super) enum OwnedCreatePodProxyOutcome {
    Ready(PodIp, Box<ExecutionBinding>),
    KueueAdmissionTimedOut(KueueAdmissionTimeout),
}

pub(super) struct OwnedCreateKueueWait<'a> {
    pub refused_rvs: Option<&'a std::collections::HashSet<String>>,
    pub gate_timer: &'a mut KueueGateTimer,
}

#[derive(Default)]
pub(super) struct PreIpWaitOptions<'a> {
    pub handoff: Option<&'a PreIpHandoff>,
    pub kueue_timeout_action: KueueAdmissionTimeoutAction,
    pub refused_kueue_rvs: Option<&'a std::collections::HashSet<String>>,
    pub kueue_gate_timer: Option<&'a mut KueueGateTimer>,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct KueueGateTimer {
    active: Option<(Option<Box<str>>, Instant)>,
}

impl KueueGateTimer {
    /// Returns the start instant for `pod_uid`'s current continuous gated
    /// streak, resetting to `now` whenever the observed pod UID changes.
    fn record_gated(&mut self, pod_uid: Option<&str>, now: Instant) -> Instant {
        match &mut self.active {
            Some((recorded_uid, since)) if recorded_uid.as_deref() == pod_uid => *since,
            slot => {
                *slot = Some((pod_uid.map(Box::from), now));
                now
            }
        }
    }

    fn since(&self) -> Option<Instant> {
        self.active.as_ref().map(|(_, since)| *since)
    }

    fn matches_uid(&self, pod_uid: Option<&str>) -> bool {
        self.active
            .as_ref()
            .is_some_and(|(recorded_uid, _)| recorded_uid.as_deref() == pod_uid)
    }

    fn clear(&mut self) {
        self.active = None;
    }
}

pub(crate) type PodVersion = (Option<String>, Option<String>);
type WaitPodStep = Option<Result<(PodIp, Option<Option<u64>>), bool>>;
type RevalidatedWaitPod =
    Result<(std::sync::Arc<SandboxPodView>, LiveExecutionSnapshot), WaitPodStep>;
fn pod_version(p: &SandboxPodView) -> PodVersion {
    (
        p.uid().map(str::to_owned),
        p.resource_version().map(str::to_owned),
    )
}
fn parse_numeric_rv(pod: &SandboxPodView) -> Option<u64> {
    pod.resource_version()?.parse::<u64>().ok()
}
fn pod_is_strictly_newer(candidate: &SandboxPodView, baseline: &SandboxPodView) -> bool {
    if candidate.uid().is_some() && candidate.uid() == baseline.uid() {
        match (parse_numeric_rv(candidate), parse_numeric_rv(baseline)) {
            (Some(c), Some(b)) => c > b,
            _ => false,
        }
    } else {
        false
    }
}
fn prefer_newer_pod_observation(
    cached: Option<std::sync::Arc<SandboxPodView>>,
    fallback: Option<&std::sync::Arc<SandboxPodView>>,
) -> Option<std::sync::Arc<SandboxPodView>> {
    match (cached, fallback) {
        (Some(c), Some(fb)) if pod_is_strictly_newer(fb, &c) => Some(std::sync::Arc::clone(fb)),
        (Some(c), _) => Some(c),
        (None, Some(fb)) if is_kueue_gpu_admission_gated_unbound(fb) => {
            Some(std::sync::Arc::clone(fb))
        }
        (None, _) => None,
    }
}
pub(super) fn is_terminal_or_deleting(pod: &SandboxPodView) -> bool {
    terminal_pod_phase(pod).is_some() || pod.is_deleting()
}
fn is_kueue_gpu_admission_gated_unbound(pod: &SandboxPodView) -> bool {
    pod.requests_gpu()
        && pod.has_kueue_scheduling_gate()
        && assigned_pod_node_name(pod).is_none()
        && assigned_pod_ip(pod).ok().flatten().is_none()
}

fn kueue_timeout_from_pod(
    sandbox_id: SandboxId,
    pod_name: &str,
    pod: &SandboxPodView,
    timeout: Duration,
) -> Option<KueueAdmissionTimeout> {
    let (Some(pod_uid), Some(resource_version)) = (
        pod.uid().and_then(|u| u.parse::<PodUid>().ok()),
        pod.resource_version()
            .and_then(|rv| PodResourceVersion::parse(rv).ok()),
    ) else {
        tracing::warn!(
            target: LOG_TARGET,
            sandbox_id = %sandbox_id,
            pod_name,
            pod_uid = ?pod.uid(),
            resource_version = ?pod.resource_version(),
            timeout_ms = timeout.as_millis() as u64,
            "skipping Kueue admission timeout: pod identity or resourceVersion is missing"
        );
        return None;
    };
    Some(KueueAdmissionTimeout {
        pod_uid,
        resource_version,
        timeout,
    })
}
fn check_pod_schedulable(pod: &SandboxPodView) -> Result<(), SubstrateError> {
    let Some(msg) = unbound_unschedulable_message(pod) else {
        return Ok(());
    };
    Err(SubstrateError::Unschedulable {
        message: format!("sandbox pod is unschedulable: {msg}"),
    })
}
fn snapshot_matches_target(
    t: &PodProxyWaitTarget<'_>,
    snap: &Option<LiveExecutionSnapshot>,
) -> Option<LiveExecutionSnapshot> {
    snap.clone()
        .filter(|s| t.pod_uid.zip(s.0.as_deref()).is_none_or(|(e, c)| e == c))
}
fn skip_cached_until(
    ver: PodVersion,
    (s, dl): (Instant, Instant),
) -> Option<(PodVersion, Instant)> {
    Some((ver, dl.min(Instant::now() + start_wait_poll_interval(s))))
}
pub(crate) fn is_skipped_cached_pod(
    sk: Option<&(PodVersion, Instant)>,
    pod: &SandboxPodView,
    now: Instant,
) -> bool {
    matches!(sk, Some((ver, due)) if ver == &pod_version(pod) && now < *due)
}
impl KubernetesSubstrate {
    async fn recv_relevant_pod_event(
        rx: &mut tokio::sync::broadcast::Receiver<pod_reflector::PodEventSignal>,
        pod_name: &str,
        wait_until: Instant,
    ) -> PodEventWake {
        loop {
            match timeout_at(wait_until, rx.recv()).await {
                Ok(Ok(
                    pod_reflector::PodEventSignal::Relisted
                    | pod_reflector::PodEventSignal::CacheDegraded,
                )) => {
                    return PodEventWake::Signal;
                }
                Ok(Ok(pod_reflector::PodEventSignal::Pod(name))) if name == pod_name => {
                    return PodEventWake::Signal;
                }
                Ok(Ok(pod_reflector::PodEventSignal::Pod(_))) => continue,
                Ok(Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped))) => {
                    tracing::debug!(
                        pod_name,
                        skipped,
                        "sandbox pod reflector event broadcast lagged during readiness wait; re-checking cache"
                    );
                    return PodEventWake::Signal;
                }
                Ok(Err(tokio::sync::broadcast::error::RecvError::Closed)) => {
                    return PodEventWake::Closed;
                }
                Err(_) => return PodEventWake::TimedOut,
            }
        }
    }

    pub(super) fn pod_reflector_degrade_at(
        &self,
        now: Instant,
        channel_closed: bool,
        fallback_since: &mut Option<Instant>,
    ) -> Option<Instant> {
        if let Some(since) = self.pod_client_index.unhealthy_since() {
            *fallback_since = None;
            return Some(since + self.budgets.readiness_quiet_reflector);
        }
        if !self.pod_reflector_ready.is_ready() {
            let since = *fallback_since.get_or_insert(now);
            return Some(since + self.budgets.readiness_quiet_reflector);
        }
        if channel_closed || self.pod_events.is_closed() {
            // Static test substrates (`PodEvents::for_test()`) start closed with no watch fault.
            let since = *fallback_since.get_or_insert(now);
            return Some(since + self.budgets.reflector_wait);
        }
        *fallback_since = None;
        None
    }

    fn pre_ip_fallback_settled_or_in_grace(
        &self,
        target: &PodProxyWaitTarget<'_>,
        for_terminal_or_absent: bool,
        closed: bool,
        fallback_since: &mut Option<Instant>,
        skipped: &Option<(PodVersion, Instant)>,
        refused_kueue_rvs: Option<&std::collections::HashSet<String>>,
    ) -> bool {
        let now = Instant::now();
        let deg_at = self.pod_reflector_degrade_at(now, closed, fallback_since);
        let cached = self.lookup_sandbox_pod(target.pod_name).filter(|pod| {
            target.names(pod)
                && !is_skipped_cached_pod(skipped.as_ref(), pod, now)
                && !refused_kueue_rvs
                    .is_some_and(|rvs| pod.resource_version().is_some_and(|rv| rvs.contains(rv)))
        });
        let alive_ok = for_terminal_or_absent || deg_at.is_none();
        cached
            .as_deref()
            .is_some_and(|pod| cached_settles_pre_ip(pod, alive_ok))
            || (!for_terminal_or_absent && deg_at.is_some_and(|due| now < due))
    }

    pub(super) async fn acquire_readiness_fallback_permit(
        &self,
        pod_name: &str,
        deadline: Instant,
        rx: &mut tokio::sync::broadcast::Receiver<pod_reflector::PodEventSignal>,
        closed: &mut bool,
        mut should_cancel: impl FnMut(bool) -> bool,
    ) -> Result<Option<ReadinessFallbackPermit>, ()> {
        let acquire = self.readiness_fallback_gate.acquire_until(deadline);
        tokio::pin!(acquire);
        let permit = loop {
            if *closed {
                break acquire.await;
            }
            tokio::select! {
                biased;
                wake = Self::recv_relevant_pod_event(rx, pod_name, deadline) => match wake {
                    PodEventWake::Signal if should_cancel(*closed) => return Err(()),
                    PodEventWake::Signal => {}
                    PodEventWake::TimedOut => break None,
                    PodEventWake::Closed => *closed = true,
                },
                permit = &mut acquire => break permit,
            }
        };
        if permit.is_some() && should_cancel(*closed) {
            return Err(());
        }
        Ok(permit)
    }

    pub(super) async fn pace_readiness_fallback_until(
        &self,
        pod_name: &str,
        deadline: Instant,
        rx: &mut tokio::sync::broadcast::Receiver<pod_reflector::PodEventSignal>,
        closed: &mut bool,
        mut should_cancel: impl FnMut(Instant, bool, bool) -> bool,
    ) -> Option<Instant> {
        if should_cancel(Instant::now(), *closed, false) {
            return None;
        }
        let pace = self.readiness_fallback_gate.pace_until(deadline);
        tokio::pin!(pace);
        let slot = loop {
            if *closed {
                break pace.await;
            }
            tokio::select! {
                biased;
                wake = Self::recv_relevant_pod_event(rx, pod_name, deadline) => match wake {
                    PodEventWake::Signal if should_cancel(Instant::now(), *closed, false) => {
                        return None;
                    }
                    PodEventWake::Signal => {}
                    PodEventWake::TimedOut => break None,
                    PodEventWake::Closed => *closed = true,
                },
                slot = &mut pace => break slot,
            }
        }?;
        (!should_cancel(slot.now(), *closed, true)).then(|| slot.commit())
    }

    /// Wait on the shared pod reflector until Kubernetes publishes `target`'s
    /// IP, sending scheduled views of `target` to `observed` once placement is
    /// recorded so [`Self::node_reported_pod_ip`] can race ahead of kubelet.
    /// Bounded `GET /pods/{name}` fallback resolution (including terminal or
    /// absence reconciliation) runs only when the reflector watch stays
    /// unhealthy past `readiness_quiet_reflector`, when a previously cached pod
    /// disappears or turns terminal, or once when a newly created pod never
    /// enters the store within `readiness_unseen_pod_fallback`.
    async fn reflect_until_pod_ip_assigned(
        &self,
        sandbox_id: SandboxId,
        target: &PodProxyWaitTarget<'_>,
        deadline: Instant,
        observed: &tokio::sync::watch::Sender<Option<SandboxPodView>>,
        options: PreIpWaitOptions<'_>,
    ) -> Result<ReflectPodIpOutcome, SubstrateError> {
        let PodProxyWaitTarget { pod_name, .. } = *target;
        let handoff = options.handoff;
        let effective_kueue_timeout = (matches!(
            options.kueue_timeout_action,
            KueueAdmissionTimeoutAction::DetectOwnedPod
        ) && target.pod_uid.is_some())
        .then_some(self.k8s.kueue_admission_timeout)
        .flatten();
        let mut channel_closed = self.pod_events.is_closed();
        let mut rx = self.pod_events.subscribe();
        let started_at = Instant::now();
        let mut unseen_fallback_at = started_at + self.budgets.readiness_unseen_pod_fallback;
        let mut seen_in_store = false;
        let mut verified_terminal_or_absent = false;
        let mut checked_terminal = handoff.and_then(PreIpHandoff::checked_term);
        let same_term =
            |t: &Option<TermKey>, p: &SandboxPodView| t.as_ref() == Some(&pod_term_key(p));
        let (mut missing_checked_alive, mut unseen_done) =
            (false, handoff.is_some_and(PreIpHandoff::unseen_get_done));
        let mut terminal_retry_at: Option<Instant> = None;
        let mut fallback_since: Option<Instant> = None;
        let mut in_degraded_mode = false;
        let mut fallback_polled = false;
        let mut next_fallback_at: Option<Instant> = None;
        let mut snapshot: Option<LiveExecutionSnapshot> = None;
        let mut skipped_cached: Option<(PodVersion, Instant)> = None;
        let mut local_gated_since = KueueGateTimer::default();
        let gated_since = options.kueue_gate_timer.unwrap_or(&mut local_gated_since);
        let mut fallback_pod: Option<std::sync::Arc<SandboxPodView>> = None;
        let is_refused_rv = |pod: &SandboxPodView| {
            options
                .refused_kueue_rvs
                .is_some_and(|rvs| pod.resource_version().is_some_and(|rv| rvs.contains(rv)))
        };
        let mut mismatched_pod_recheck: Option<(PodVersion, Instant)> = None;

        while Instant::now() < deadline {
            let mut unverified_terminal_or_absent = false;
            let cached_pod = self.lookup_sandbox_pod(pod_name);
            let effective_pod =
                prefer_newer_pod_observation(cached_pod.clone(), fallback_pod.as_ref());
            if let (Some(cached), Some(fb)) = (cached_pod.as_ref(), fallback_pod.as_ref())
                && !pod_is_strictly_newer(fb, cached)
            {
                fallback_pod = None;
            }
            match effective_pod {
                Some(pod) if target.names(&pod) => {
                    mismatched_pod_recheck = None;
                    if cached_pod.is_some() {
                        seen_in_store = true;
                        missing_checked_alive = false;
                    }
                    let cur_version = pod_version(&pod);
                    if is_terminal_or_deleting(&pod) {
                        gated_since.clear();
                        skipped_cached = None;
                        unverified_terminal_or_absent =
                            !verified_terminal_or_absent && !same_term(&checked_terminal, &pod);
                    } else if !is_skipped_cached_pod(skipped_cached.as_ref(), &pod, Instant::now())
                    {
                        if is_kueue_gpu_admission_gated_unbound(&pod) {
                            if is_refused_rv(&pod) {
                                skipped_cached =
                                    skip_cached_until(cur_version, (started_at, deadline));
                                continue;
                            }
                            if let Some(kueue_timeout) = effective_kueue_timeout {
                                let now = Instant::now();
                                let since = gated_since.record_gated(pod.uid(), now);
                                if since
                                    .checked_add(kueue_timeout)
                                    .is_some_and(|due| due <= deadline && now >= due)
                                {
                                    if let Some(kt) = kueue_timeout_from_pod(
                                        sandbox_id,
                                        pod_name,
                                        &pod,
                                        kueue_timeout,
                                    ) {
                                        return Ok(ReflectPodIpOutcome::KueueAdmissionTimedOut(kt));
                                    }
                                    skipped_cached =
                                        skip_cached_until(cur_version, (started_at, deadline));
                                    continue;
                                }
                            }
                        } else {
                            gated_since.clear();
                        }
                        verified_terminal_or_absent = false;
                        checked_terminal = None;
                        terminal_retry_at = None;
                        match self
                            .step_cached_wait_pod(
                                (sandbox_id, target, (started_at, deadline)),
                                pod,
                                (&mut snapshot, &mut skipped_cached),
                                (observed, handoff),
                            )
                            .await?
                        {
                            Some(Ok((pod_ip, live_rv))) => {
                                if let (Some(h), Some(rv)) = (handoff, live_rv) {
                                    h.record_live_get(rv);
                                }
                                return Ok(ReflectPodIpOutcome::Assigned(
                                    (pod_ip, PodIpSource::Published),
                                    "reflector",
                                ));
                            }
                            None => {
                                observed.send_replace(None);
                                return Ok(ReflectPodIpOutcome::TimedOut);
                            }
                            Some(Err(is_term)) => unverified_terminal_or_absent = is_term,
                        }
                    }
                }
                Some(pod) => {
                    gated_since.clear();
                    fallback_pod = None;
                    skipped_cached = None;
                    let ver = pod_version(&pod);
                    let now = Instant::now();
                    if mismatched_pod_recheck
                        .as_ref()
                        .is_none_or(|(checked, due)| *checked != ver || now >= *due)
                    {
                        snapshot = self
                            .live_execution_snapshot(sandbox_id, target.generation)
                            .await?;
                        if snapshot_matches_target(target, &snapshot).is_none() {
                            observed.send_replace(None);
                            return Ok(ReflectPodIpOutcome::TimedOut);
                        }
                        mismatched_pod_recheck =
                            Some((ver, Instant::now() + start_wait_poll_interval(started_at)));
                    }
                }
                None if seen_in_store => {
                    // Cache miss after a watch fault or relist is not concrete
                    // evidence that the pod was admitted or deleted; preserve
                    // `gated_since` and `fallback_pod` until a live
                    // observation invalidates them.
                    skipped_cached = None;
                    mismatched_pod_recheck = None;
                    checked_terminal = None;
                    unverified_terminal_or_absent =
                        !verified_terminal_or_absent && !missing_checked_alive;
                }
                None => {
                    // Reflector cache has not seen this pod yet; preserve any
                    // `gated_since` state fed by fallback GET observations.
                    skipped_cached = None;
                    mismatched_pod_recheck = None;
                }
            }

            let now = Instant::now();
            if now >= deadline {
                break;
            }
            let skip_due = skipped_cached.as_ref().map(|(_, due)| *due);
            let mismatch_due = mismatched_pod_recheck.as_ref().map(|(_, due)| *due);
            let has_checkable_gated_pod = prefer_newer_pod_observation(
                self.lookup_sandbox_pod(pod_name),
                fallback_pod.as_ref(),
            )
            .is_some_and(|pod| {
                target.names(&pod)
                    && !is_terminal_or_deleting(&pod)
                    && is_kueue_gpu_admission_gated_unbound(&pod)
                    && !is_refused_rv(&pod)
                    && gated_since.matches_uid(pod.uid())
            });
            let kueue_due = has_checkable_gated_pod
                .then_some(effective_kueue_timeout)
                .flatten()
                .and_then(|timeout| {
                    gated_since
                        .since()
                        .and_then(|since| since.checked_add(timeout))
                })
                .map(|due| skip_due.map_or(due, |s| due.max(s)));
            let deg_at = self.pod_reflector_degrade_at(now, channel_closed, &mut fallback_since);
            if unverified_terminal_or_absent {
                next_fallback_at = Some(deadline.min(terminal_retry_at.unwrap_or(now)));
            } else if verified_terminal_or_absent {
                next_fallback_at = None;
            } else if let Some(deg_due) = deg_at {
                missing_checked_alive = false;
                let floor = if fallback_polled {
                    now + start_wait_poll_interval(started_at)
                } else {
                    now
                };
                if !in_degraded_mode || next_fallback_at.is_none() {
                    in_degraded_mode = true;
                    next_fallback_at = Some(deadline.min(deg_due.max(floor)));
                }
            } else {
                in_degraded_mode = false;
                fallback_polled = false;
                next_fallback_at =
                    (!seen_in_store && !unseen_done).then(|| deadline.min(unseen_fallback_at));
            }
            next_fallback_at = next_fallback_at.into_iter().chain(skip_due).min();

            let wait_until = next_fallback_at
                .into_iter()
                .chain(kueue_due)
                .chain(mismatch_due)
                .fold(deadline, Instant::min);
            if channel_closed {
                tokio::time::sleep_until(wait_until).await;
            } else if Instant::now() < wait_until
                && matches!(
                    Self::recv_relevant_pod_event(&mut rx, pod_name, wait_until).await,
                    PodEventWake::Closed
                )
            {
                channel_closed = true;
            }

            let now = Instant::now();
            if let (Some(kueue_timeout), Some(due)) = (effective_kueue_timeout, kueue_due)
                && due <= deadline
                && now >= due
                && let Some(pod) = prefer_newer_pod_observation(
                    self.lookup_sandbox_pod(pod_name),
                    fallback_pod.as_ref(),
                )
                .filter(|pod| {
                    target.names(pod)
                        && !is_terminal_or_deleting(pod)
                        && !is_skipped_cached_pod(skipped_cached.as_ref(), pod, now)
                })
                && is_kueue_gpu_admission_gated_unbound(&pod)
                && !is_refused_rv(&pod)
                && gated_since.matches_uid(pod.uid())
            {
                if let Some(kt) = kueue_timeout_from_pod(sandbox_id, pod_name, &pod, kueue_timeout)
                {
                    return Ok(ReflectPodIpOutcome::KueueAdmissionTimedOut(kt));
                }
                fallback_pod = None;
                skipped_cached = skip_cached_until(pod_version(&pod), (started_at, deadline));
                continue;
            }
            if now >= deadline {
                break;
            }
            if next_fallback_at.is_none_or(|due| now < due) {
                continue;
            }

            let cached = self.lookup_sandbox_pod(pod_name).filter(|pod| {
                target.names(pod)
                    && !is_skipped_cached_pod(skipped_cached.as_ref(), pod, now)
                    && !is_refused_rv(pod)
            });
            let deg_at = self.pod_reflector_degrade_at(now, channel_closed, &mut fallback_since);
            let healthy_now = deg_at.is_none();
            if cached.as_deref().is_some_and(|pod| {
                cached_settles_pre_ip(pod, healthy_now)
                    || (is_terminal_or_deleting(pod)
                        && (verified_terminal_or_absent
                            || (healthy_now && same_term(&checked_terminal, pod))))
            }) {
                next_fallback_at = None;
                continue;
            }
            let is_term = unverified_terminal_or_absent
                || cached.as_deref().is_some_and(|pod| {
                    is_terminal_or_deleting(pod) && !same_term(&checked_terminal, pod)
                });
            if !is_term
                && let Some(deg_due) = deg_at
                && now < deg_due
            {
                in_degraded_mode = true;
                next_fallback_at = Some(deadline.min(deg_due));
                continue;
            }

            let fallback_deadline = kueue_due.map_or(deadline, |due| due.min(deadline));
            let mut unseen_dispatched = false;
            let admitted = self
                .acquire_readiness_fallback_permit(
                    pod_name,
                    fallback_deadline,
                    &mut rx,
                    &mut channel_closed,
                    |is_closed| {
                        self.pre_ip_fallback_settled_or_in_grace(
                            target,
                            is_term,
                            is_closed,
                            &mut fallback_since,
                            &skipped_cached,
                            options.refused_kueue_rvs,
                        )
                    },
                )
                .await;
            let res = match admitted {
                Ok(Some(permit)) => self
                    .fallback_resolve_pod_ip_for_readiness_owned(
                        sandbox_id,
                        target,
                        crate::pod_ops::ReadinessFallbackLookup {
                            deadline: fallback_deadline,
                            bypass_settled_cache: false,
                            for_terminal_or_absent: is_term,
                            skipped_cached: skipped_cached.as_ref(),
                            refused_kueue_rvs: options.refused_kueue_rvs,
                        },
                        permit,
                        observed,
                        (&mut fallback_since, &mut unseen_dispatched),
                    )
                    .await
                    .map_err(|(e, _)| e),
                Ok(None) => Ok((
                    ReadinessFallback::TimedOut {
                        dispatched_get: false,
                    },
                    None,
                    None,
                )),
                Err(()) => Ok((ReadinessFallback::DeferredInGrace, None, None)),
            };
            if !seen_in_store && unseen_dispatched {
                unseen_done = true;
                if let Some(h) = handoff {
                    h.mark_unseen_get_done();
                }
            }
            let (outcome, persisted_state, deferred_metadata) = res?;
            if let (Some(h), Some(ps)) = (handoff, persisted_state) {
                h.set_persisted(ps);
            }
            if matches!(outcome, ReadinessFallback::DeferredInGrace) {
                next_fallback_at = None;
                continue;
            }
            fallback_polled = true;
            let mut backoff = deadline.min(Instant::now() + start_wait_poll_interval(started_at));
            match outcome {
                ReadinessFallback::DeferredInGrace => {}
                ReadinessFallback::Ip(resolved, rv) => {
                    gated_since.clear();
                    if let Some(h) = handoff {
                        h.set_deferred_metadata(deferred_metadata);
                        if resolved.1 == PodIpSource::Published {
                            h.record_live_get(rv);
                        }
                    }
                    return Ok(ReflectPodIpOutcome::Assigned(resolved, "fallback_get"));
                }
                ReadinessFallback::PendingAlive { observed_pod, .. } => {
                    if let Some(pod) = observed_pod.as_ref().filter(|p| {
                        target.names(p)
                            && !is_terminal_or_deleting(p)
                            && is_kueue_gpu_admission_gated_unbound(p)
                            && !is_refused_rv(p)
                    }) {
                        if let Some(kueue_timeout) = effective_kueue_timeout {
                            let now = Instant::now();
                            let since = gated_since.record_gated(pod.uid(), now);
                            if since
                                .checked_add(kueue_timeout)
                                .is_some_and(|due| due <= deadline && now >= due)
                            {
                                if let Some(kt) =
                                    kueue_timeout_from_pod(sandbox_id, pod_name, pod, kueue_timeout)
                                {
                                    return Ok(ReflectPodIpOutcome::KueueAdmissionTimedOut(kt));
                                }
                                fallback_pod = None;
                            } else {
                                fallback_pod = Some(std::sync::Arc::clone(pod));
                            }
                        }
                    } else {
                        gated_since.clear();
                        fallback_pod = observed_pod
                            .filter(|pod| target.names(pod) && !is_terminal_or_deleting(pod));
                    }
                    if is_term {
                        if let Some(tp) = cached.as_deref().filter(|p| is_terminal_or_deleting(p)) {
                            checked_terminal = Some(pod_term_key(tp));
                        } else if self.lookup_sandbox_pod(pod_name).is_none() {
                            missing_checked_alive = true;
                        }
                    }
                    if !seen_in_store && !unseen_done {
                        unseen_fallback_at = unseen_fallback_at.max(backoff);
                    }
                    verified_terminal_or_absent = false;
                    terminal_retry_at = None;
                }
                ReadinessFallback::TerminalOrAbsent => {
                    gated_since.clear();
                    fallback_pod = None;
                    verified_terminal_or_absent = true;
                    terminal_retry_at = None;
                }
                ReadinessFallback::TimedOut { dispatched_get } => {
                    let now = Instant::now();
                    if let (Some(kueue_timeout), Some(due)) = (effective_kueue_timeout, kueue_due)
                        && due <= deadline
                        && now >= due
                        && let Some(pod) = prefer_newer_pod_observation(
                            self.lookup_sandbox_pod(pod_name),
                            fallback_pod.as_ref(),
                        )
                        .filter(|pod| {
                            target.names(pod)
                                && !is_terminal_or_deleting(pod)
                                && !is_skipped_cached_pod(skipped_cached.as_ref(), pod, now)
                        })
                        && is_kueue_gpu_admission_gated_unbound(&pod)
                        && !is_refused_rv(&pod)
                        && gated_since.matches_uid(pod.uid())
                    {
                        if let Some(kt) =
                            kueue_timeout_from_pod(sandbox_id, pod_name, &pod, kueue_timeout)
                        {
                            return Ok(ReflectPodIpOutcome::KueueAdmissionTimedOut(kt));
                        }
                        fallback_pod = None;
                        skipped_cached =
                            skip_cached_until(pod_version(&pod), (started_at, deadline));
                    }
                    if !dispatched_get && !kueue_due.is_some_and(|due| due < deadline) {
                        backoff = deadline;
                    }
                    if !seen_in_store && !unseen_done {
                        unseen_fallback_at = unseen_fallback_at.max(backoff);
                    }
                    if is_term {
                        terminal_retry_at = Some(backoff);
                    }
                }
            }
            snapshot = None;
            next_fallback_at = Some(backoff);
        }

        Ok(ReflectPodIpOutcome::TimedOut)
    }

    async fn step_cached_wait_pod(
        &self,
        (sandbox_id, target, window): (SandboxId, &PodProxyWaitTarget<'_>, (Instant, Instant)),
        mut pod: std::sync::Arc<SandboxPodView>,
        (snapshot, skipped): (
            &mut Option<LiveExecutionSnapshot>,
            &mut Option<(PodVersion, Instant)>,
        ),
        (observed, handoff): (
            &tokio::sync::watch::Sender<Option<SandboxPodView>>,
            Option<&PreIpHandoff>,
        ),
    ) -> Result<WaitPodStep, SubstrateError> {
        *skipped = None;
        let cached_ver = pod_version(&pod);
        let retry_disp = PlacementRetryDisposition::RetryConverges;
        let (generation, mut live_rv) = (target.generation, None);
        if snapshot.is_none() {
            *snapshot = self.live_execution_snapshot(sandbox_id, generation).await?;
        }
        let Some(mut cur_snap) = snapshot_matches_target(target, snapshot) else {
            return Ok(None);
        };
        if let Some(h) = handoff {
            h.set_persisted(cur_snap.to_persisted_state());
        }
        let parse_rv = |p: &SandboxPodView| p.resource_version()?.parse().ok();
        let cur_ip = assigned_pod_ip(&pod)?.map(|ip| ip.to_string());
        let same_uid = cur_snap.0.as_deref() == pod.uid();
        let stale_ip = same_uid && cur_snap.3.is_some() && cur_ip.is_some() && cur_snap.3 != cur_ip;
        let unpinned_unsched = (target.pod_uid.is_none() || !self.pod_reflector_watch_healthy())
            && check_pod_schedulable(&pod).is_err();
        let unpinned_live = cur_ip.is_some() || assigned_pod_node_name(&pod).is_some();
        let uid_reval =
            !same_uid && (cur_snap.0.is_some() || (target.pod_uid.is_none() && unpinned_live));
        let ctx = (sandbox_id, target, window);
        if pod.uid().is_none() || uid_reval || stale_ip || unpinned_unsched {
            match self
                .revalidate_wait_pod(ctx, cached_ver.clone(), (snapshot, skipped))
                .await?
            {
                Ok((fp, fs)) => (live_rv, pod, cur_snap) = (Some(parse_rv(&fp)), fp, fs),
                Err(step) => return Ok(step),
            }
        }
        check_pod_schedulable(&pod)?;
        if unpinned_unsched && assigned_pod_ip(&pod)?.is_none() {
            *skipped = skip_cached_until(cached_ver.clone(), window);
        }
        if should_defer_pre_probe_metadata(target, cur_snap.is_recovering()) {
            if let Some(pod_ip) = assigned_pod_ip(&pod)? {
                if live_rv.is_none() {
                    *snapshot = self.live_execution_snapshot(sandbox_id, generation).await?;
                    let Some(fresh_snap) = snapshot_matches_target(target, snapshot) else {
                        return Ok(None);
                    };
                    let ip_s = pod_ip.to_string();
                    let stale_snap = fresh_snap.0.as_deref() != pod.uid()
                        || fresh_snap.3.as_deref().is_some_and(|rip| rip != ip_s);
                    cur_snap = fresh_snap;
                    if stale_snap {
                        match self
                            .revalidate_wait_pod(ctx, cached_ver.clone(), (snapshot, skipped))
                            .await?
                        {
                            Ok((fp, fs)) => {
                                (live_rv, pod, cur_snap) = (Some(parse_rv(&fp)), fp, fs);
                            }
                            Err(step) => return Ok(step),
                        }
                    }
                }
                let Some(pod_ip) = assigned_pod_ip(&pod)? else {
                    *skipped = skip_cached_until(cached_ver, window);
                    return Ok(Some(Err(false)));
                };
                if let Some(h) = handoff {
                    h.set_persisted(cur_snap.to_persisted_state());
                    h.set_deferred_metadata(Some(DeferredPodMetadata {
                        pod: std::sync::Arc::clone(&pod),
                        pod_ip,
                        observed_row_uid: cur_snap.0.clone(),
                        observed_row_updated_at: cur_snap.1,
                        observed_row_recovering: cur_snap.is_recovering(),
                    }));
                }
                if assigned_pod_node_name(&pod).is_some() {
                    observed.send_replace(Some((*pod).clone()));
                }
                return Ok(Some(Ok((pod_ip, live_rv))));
            }
            if assigned_pod_node_name(&pod).is_some()
                && target.pod_uid.is_some_and(|u| Some(u) == pod.uid())
            {
                observed.send_replace(Some((*pod).clone()));
            }
            return Ok(Some(Err(false)));
        }
        if let Some(mut pod_ip) = assigned_pod_ip(&pod)? {
            for is_retry in [false, true] {
                let node_name = assigned_pod_node_name(&pod);
                let place_worker =
                    cur_snap.4 && cur_snap.2.as_deref() != node_name && node_name.is_some();
                let ip_str = pod_ip.to_string();
                let gf = (generation, cur_snap.pod_fence());
                let pi = (&*pod, Some(ip_str.as_str()));
                let pr = (place_worker, retry_disp);
                let persisted = match self
                    .remember_fenced_pod_metadata(sandbox_id, gf, pi, pr)
                    .await
                {
                    Ok(out) => out,
                    Err(e) if proxy_reresolve::is_transient_reresolve_error(&e) => {
                        *skipped = skip_cached_until(cached_ver, window);
                        return Ok(Some(Err(false)));
                    }
                    Err(e) => return Err(e),
                };
                match persisted {
                    (Some((_, placed)), rejected) => {
                        if let Some(h) = handoff {
                            let pn = placed
                                .and(node_name)
                                .or(cur_snap.2.as_deref())
                                .map(str::to_owned);
                            let allow = cur_snap.4 && !rejected;
                            let tu = pod.uid().map(str::to_owned);
                            h.set_persisted(ReadinessPersistedState(pn, tu, None, allow));
                        }
                        break;
                    }
                    (None, _) if !is_retry => {
                        let reval =
                            self.revalidate_wait_pod(ctx, cached_ver.clone(), (snapshot, skipped));
                        match reval.await? {
                            Ok((fp, fs)) => match assigned_pod_ip(&fp)? {
                                Some(fip) => {
                                    (live_rv, pod, pod_ip, cur_snap) =
                                        (Some(parse_rv(&fp)), fp, fip, fs);
                                    if should_defer_pre_probe_metadata(
                                        target,
                                        cur_snap.is_recovering(),
                                    ) {
                                        if let Some(h) = handoff {
                                            h.set_persisted(cur_snap.to_persisted_state());
                                            h.set_deferred_metadata(Some(DeferredPodMetadata {
                                                pod: std::sync::Arc::clone(&pod),
                                                pod_ip,
                                                observed_row_uid: cur_snap.0.clone(),
                                                observed_row_updated_at: cur_snap.1,
                                                observed_row_recovering: cur_snap.is_recovering(),
                                            }));
                                        }
                                        if assigned_pod_node_name(&pod).is_some() {
                                            observed.send_replace(Some((*pod).clone()));
                                        }
                                        return Ok(Some(Ok((pod_ip, live_rv))));
                                    }
                                }
                                None => {
                                    *skipped = skip_cached_until(cached_ver, window);
                                    return Ok(Some(Err(false)));
                                }
                            },
                            Err(step) => return Ok(step),
                        }
                    }
                    (None, _) => {
                        *skipped = skip_cached_until(cached_ver, window);
                        return Ok(Some(Err(false)));
                    }
                }
            }
            if assigned_pod_node_name(&pod).is_some() {
                observed.send_replace(Some((*pod).clone()));
            }
            return Ok(Some(Ok((pod_ip, live_rv))));
        }
        let (mut node_name, pod_uid, allow) = (assigned_pod_node_name(&pod), pod.uid(), cur_snap.4);
        let needs_place = allow && cur_snap.2.as_deref() != node_name;
        let adopts = allow && pod_uid.is_some() && cur_snap.0.as_deref() != pod_uid;
        let mut execution_ended = false;
        if node_name.is_some() && (needs_place || adopts) {
            let fence = cur_snap.pod_fence();
            let res = if adopts {
                let (gf, pr) = ((generation, fence), (needs_place, retry_disp));
                self.remember_fenced_pod_metadata(sandbox_id, gf, (&*pod, None), pr)
                    .await
                    .map(|(o, _)| o.is_some())
            } else {
                let exp = ExpectedExecutionPod(generation, fence, pod_uid);
                self.remember_fenced_pod_node_placement(sandbox_id, &pod, Some(exp), retry_disp)
                    .await
                    .map(|o| o.is_some())
            };
            let persisted = match res {
                Ok(ok) => ok,
                Err(e) if proxy_reresolve::is_transient_reresolve_error(&e) => {
                    *skipped = skip_cached_until(cached_ver, window);
                    return Ok(Some(Err(false)));
                }
                Err(e) => return Err(e),
            };
            if persisted {
                *snapshot = self.live_execution_snapshot(sandbox_id, generation).await?;
                if let (Some(h), Some(snap)) = (handoff, snapshot.as_ref()) {
                    h.set_persisted(snap.to_persisted_state());
                }
            } else {
                (*skipped, *snapshot, node_name) =
                    (skip_cached_until(cached_ver, window), None, None);
            }
            execution_ended = persisted && snapshot_matches_target(target, snapshot).is_none();
        }
        if node_name.is_some() && !execution_ended {
            observed.send_replace(Some((*pod).clone()));
        }
        Ok((!execution_ended).then_some(Err(false)))
    }
    async fn revalidate_wait_pod(
        &self,
        (sandbox_id, target, window): (SandboxId, &PodProxyWaitTarget<'_>, (Instant, Instant)),
        attempted_version: PodVersion,
        (snapshot, skipped): (
            &mut Option<LiveExecutionSnapshot>,
            &mut Option<(PodVersion, Instant)>,
        ),
    ) -> Result<RevalidatedWaitPod, SubstrateError> {
        *snapshot = self
            .live_execution_snapshot(sandbox_id, target.generation)
            .await?;
        let Some(pre_snap) = snapshot_matches_target(target, snapshot) else {
            return Ok(Err(None));
        };
        let why = "failed to verify Kubernetes sandbox pod during readiness wait";
        let kind = ResolutionGetKind::FreshConfirmation;
        let get_res = self
            .get_pod_for_resolution(target.pod_name, Some(window.1), kind, why)
            .await;
        let is_terminal = match get_res {
            Ok(PodGet::Observed(Some(fp)))
                if target.names(&fp) && !is_terminal_or_deleting(&fp) =>
            {
                match check_pod_schedulable(&fp) {
                    Ok(()) => return Ok(Ok((fp, pre_snap))),
                    Err(err) => {
                        *snapshot = self
                            .live_execution_snapshot(sandbox_id, target.generation)
                            .await?;
                        let Some(post) = snapshot_matches_target(target, snapshot) else {
                            return Ok(Err(None));
                        };
                        let post_uid = post.0.as_deref();
                        let adoptable = post_uid.is_none()
                            && post.is_creating()
                            && post.1 == pre_snap.1
                            && pre_snap.0.is_none()
                            && fp.uid().is_some();
                        let uid_mis = target.pod_uid.is_some_and(|u| {
                            fp.uid() != Some(u) || post_uid.is_some_and(|c| c != u)
                        });
                        if !uid_mis && (post_uid == fp.uid() || adoptable) {
                            return Err(err);
                        }
                        false
                    }
                }
            }
            Ok(PodGet::Observed(_)) => true,
            Ok(PodGet::TimedOut)
            | Err(SubstrateError::Timeout { .. } | SubstrateError::KubeApiUnavailable { .. }) => {
                false
            }
            Err(err) => return Err(err),
        };
        *skipped = skip_cached_until(attempted_version, window);
        Ok(Err(Some(Err(is_terminal))))
    }

    /// The pod IP the pod's node reports for it, once `observed` places the
    /// pod. The node manager reads it from the pod's network namespace when
    /// it allocates the sandbox's network, so the node knows it before
    /// kubelet's status sync publishes the same address. Only an address
    /// reported for this execution generation and the observed pod's UID is
    /// taken, as a candidate the readiness probe must confirm before anything
    /// records it. Only a wait that knows its pod's UID can confirm one.
    async fn node_reported_pod_ip(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        expected_pod_uid: Option<&str>,
        mut observed: tokio::sync::watch::Receiver<Option<SandboxPodView>>,
    ) -> Option<PodIp> {
        let expected_pod_uid = expected_pod_uid?;
        let pod = observed
            .wait_for(|pod| {
                pod.as_ref().is_some_and(|pod| {
                    pod.uid() == Some(expected_pod_uid) && assigned_pod_node_name(pod).is_some()
                })
            })
            .await
            .ok()?
            .clone()?;
        let node_name = assigned_pod_node_name(&pod)?;
        let pod_uid = pod.uid()?;
        let target = NodeApiTarget {
            managed_by: pplx_space_node_model::NodeManagedBy::Kubernetes,
            role: SpaceNodeRole::Worker,
            direct_endpoint: None,
            substrate_node_id: Some(node_name),
        };
        let started_at = Instant::now();
        let mut worker = None;
        loop {
            if worker.is_none()
                && let Ok(endpoint) = self.try_resolve_node_api_endpoint(&target)
            {
                worker = Self::worker_client_at(&endpoint, POD_WORKER_CONNECT_TIMEOUT).await;
            }
            if let Some(client) = worker.as_mut() {
                let state = timeout(
                    POD_WORKER_CONNECT_TIMEOUT,
                    client.sandbox_state(pplx_space_sbx_mgr_client::proto::StateRequest {
                        sandbox_ids: vec![sandbox_id.to_string()],
                    }),
                )
                .await;
                match state {
                    Ok(Ok(response)) => {
                        if let Some(pod_ip) = node_reported_address(
                            response.into_inner().sandboxes,
                            sandbox_id,
                            generation,
                            pod_uid,
                        ) {
                            return Some(pod_ip);
                        }
                    }
                    Ok(Err(_)) | Err(_) => worker = None,
                }
            }
            tokio::time::sleep(start_wait_poll_interval(started_at)).await;
        }
    }

    /// One-shot lookup of the pod IP reported by `node_name`'s worker for
    /// `(sandbox_id, generation, pod_uid)`, used when recovery observes a
    /// scheduled pod before kubelet publishes `status.podIP`.
    pub(crate) async fn probe_node_reported_pod_ip(
        &self,
        sandbox_id: SandboxId,
        node_name: &str,
        generation: i64,
        pod_uid: &str,
    ) -> Option<PodIp> {
        let target = NodeApiTarget {
            managed_by: pplx_space_node_model::NodeManagedBy::Kubernetes,
            role: SpaceNodeRole::Worker,
            direct_endpoint: None,
            substrate_node_id: Some(node_name),
        };
        let endpoint = self.try_resolve_node_api_endpoint(&target).ok()?;
        let mut client = Self::worker_client_at(&endpoint, POD_WORKER_CONNECT_TIMEOUT).await?;
        let response = timeout(
            POD_WORKER_CONNECT_TIMEOUT,
            client.sandbox_state(pplx_space_sbx_mgr_client::proto::StateRequest {
                sandbox_ids: vec![sandbox_id.to_string()],
            }),
        )
        .await
        .ok()?
        .ok()?;
        node_reported_address(
            response.into_inner().sandboxes,
            sandbox_id,
            generation,
            pod_uid,
        )
    }

    pub(super) async fn wait_for_pod_ip_assignment(
        &self,
        metric_identity: crate::metrics::sandbox::api::SandboxApiMetricIdentity,
        sandbox_id: SandboxId,
        target: &PodProxyWaitTarget<'_>,
        deadline: Instant,
        refusal: Option<&(super::pod_sandbox_rejections::RejectionWait, bool)>,
        options: PreIpWaitOptions<'_>,
    ) -> Result<PodIpWaitOutcome, SubstrateError> {
        let PodProxyWaitTarget {
            pod_name,
            pod_uid,
            generation,
        } = *target;
        let default_handoff = PreIpHandoff::default();
        let handoff = Some(options.handoff.unwrap_or(&default_handoff));
        let reflect_options = PreIpWaitOptions {
            handoff,
            kueue_timeout_action: options.kueue_timeout_action,
            refused_kueue_rvs: options.refused_kueue_rvs,
            kueue_gate_timer: options.kueue_gate_timer,
        };
        let started_at = Instant::now();
        let recorded_refusal = || refusal.and_then(|(wait, fail_fast)| wait.recorded(*fail_fast));
        let has_cached_pod_ip = || {
            self.lookup_sandbox_pod(pod_name).is_some_and(|pod| {
                target.names(&pod) && assigned_pod_ip(&pod).ok().flatten().is_some()
            })
        };
        if let Some((wait, _)) = refusal
            && let Some(invalid) = wait.recorded(false)
            && !has_cached_pod_ip()
        {
            return Err(invalid);
        }
        let initial_ip = if let Some(rejection) = recorded_refusal() {
            tokio::select! {
                biased;
                outcome = timeout_at(
                    deadline,
                    self.resolve_pod_ip_for_readiness(sandbox_id, target, deadline, handoff),
                ) => match outcome {
                    Ok(Ok(Some(resolved))) => Some(resolved),
                    Ok(Ok(None)) | Ok(Err(_)) | Err(_) => {
                        return Err(recorded_refusal().unwrap_or(rejection));
                    }
                },
                invalid = async {
                    match refusal {
                        Some((wait, _)) => {
                            let invalid = wait.refused(false).await;
                            if has_cached_pod_ip() {
                                std::future::pending().await
                            } else {
                                invalid
                            }
                        }
                        None => std::future::pending().await,
                    }
                } => return Err(invalid),
            }
        } else {
            let resolve =
                self.resolve_cached_pod_ip_for_readiness(sandbox_id, target, deadline, handoff);
            tokio::pin!(resolve);
            let first = tokio::select! {
                biased;
                outcome = &mut resolve => match outcome {
                    Ok(resolved) => Ok(resolved),
                    Err(err) => return Err(recorded_refusal().unwrap_or(err)),
                },
                rejection = async {
                    match refusal {
                        Some((wait, fail_fast)) => wait.refused(*fail_fast).await,
                        None => std::future::pending().await,
                    }
                } => Err(rejection),
            };
            match first {
                Ok(resolved) => resolved,
                Err(rejection) if !has_cached_pod_ip() => return Err(rejection),
                Err(rejection) => match timeout_at(deadline, &mut resolve).await {
                    Ok(Ok(Some(resolved))) => Some(resolved),
                    Ok(Ok(None)) | Ok(Err(_)) | Err(_) => {
                        return Err(recorded_refusal().unwrap_or(rejection));
                    }
                },
            }
        };
        if let Some((ip, source)) = initial_ip {
            if let Some(timer) = reflect_options.kueue_gate_timer {
                timer.clear();
            }
            record_pod_ip_ready(metric_identity, sandbox_id, started_at, "cached");
            return Ok(PodIpWaitOutcome::Assigned(ip, source));
        }
        if let Some(rejection) = recorded_refusal() {
            return Err(rejection);
        }
        if Instant::now() >= deadline {
            return Ok(PodIpWaitOutcome::TimedOut);
        }

        let raced = async {
            // The pod's node usually reports the address before Kubernetes does;
            // whichever answers first binds the execution.
            let (observed, observed_by_node) = tokio::sync::watch::channel(None);
            // Both waits are large futures; keep them off the caller's stack.
            let kubernetes = Box::pin(
                self.reflect_until_pod_ip_assigned(
                    sandbox_id,
                    target,
                    deadline,
                    &observed,
                    reflect_options,
                )
                .instrument(tracing::info_span!(
                    "substrate.k8s.reflect_pod_ip",
                    sandbox_id = %sandbox_id,
                    pod_name = %pod_name,
                    namespace = %self.k8s.sandbox_namespace,
                )),
            );
            let node_reported = Box::pin(
                self.node_reported_pod_ip(sandbox_id, generation, pod_uid, observed_by_node)
                    .instrument(tracing::info_span!(
                        "substrate.k8s.node_pod_ip",
                        sandbox_id = %sandbox_id,
                    )),
            );
            tokio::select! {
                kubernetes = kubernetes => kubernetes,
                Some(pod_ip) = node_reported => {
                    Ok(ReflectPodIpOutcome::Assigned((pod_ip, PodIpSource::NodeReported), "node"))
                }
            }
        };
        let resolved = tokio::select! {
            biased;
            outcome = timeout_at(deadline, raced) => match outcome {
                Ok(Ok(resolved)) => resolved,
                Err(_) => ReflectPodIpOutcome::TimedOut,
                Ok(Err(err)) => return Err(recorded_refusal().unwrap_or(err)),
            },
            rejection = async {
                match refusal {
                    Some((refusal, fail_fast)) => refusal.refused(*fail_fast).await,
                    None => std::future::pending().await,
                }
            } => return Err(rejection),
        };
        match resolved {
            ReflectPodIpOutcome::Assigned((ip, source), label) => {
                record_pod_ip_ready(metric_identity, sandbox_id, started_at, label);
                return Ok(PodIpWaitOutcome::Assigned(ip, source));
            }
            ReflectPodIpOutcome::KueueAdmissionTimedOut(kt) => {
                return Ok(PodIpWaitOutcome::KueueAdmissionTimedOut(kt));
            }
            ReflectPodIpOutcome::TimedOut => {}
        }
        if let Some(rejection) = recorded_refusal() {
            return Err(rejection);
        }
        Ok(PodIpWaitOutcome::TimedOut)
    }

    pub(super) fn wait_for_pod_proxy_reachable<'a>(
        &'a self,
        metric_identity: crate::metrics::sandbox::api::SandboxApiMetricIdentity,
        sandbox_id: SandboxId,
        target: PodProxyWaitTarget<'a>,
        phase: &'static str,
        // Phase deadline of the enclosing budget-bounded wait (see
        // `ready_phase_deadline`). The configured data-plane timeout is
        // clamped to it so this wait's phase-tagged timeout fires before
        // the outer budget swallows it into a generic phase-less one.
        phase_deadline: Instant,
    ) -> BoxedReadinessFuture<'a, (PodIp, ExecutionBinding)> {
        Box::pin(async move {
            let data_plane_deadline = Instant::now()
                .checked_add(self.k8s.create_data_plane_ready_timeout)
                .map_or(phase_deadline, |d| d.min(phase_deadline));
            match self
                .wait_for_pod_proxy_reachable_unboxed(
                    metric_identity,
                    sandbox_id,
                    target,
                    phase,
                    (data_plane_deadline, None),
                    PreIpWaitOptions::default(),
                )
                .await?
            {
                OwnedCreatePodProxyOutcome::Ready(pod_ip, binding) => Ok((pod_ip, *binding)),
                OwnedCreatePodProxyOutcome::KueueAdmissionTimedOut(_) => {
                    unreachable!("observe-only proxy wait cannot emit KueueAdmissionTimedOut")
                }
            }
        })
    }

    pub(super) fn wait_for_owned_create_pod_proxy_reachable<'a>(
        &'a self,
        metric_identity: crate::metrics::sandbox::api::SandboxApiMetricIdentity,
        sandbox_id: SandboxId,
        target: PodProxyWaitTarget<'a>,
        phase: &'static str,
        data_plane_deadline: Instant,
        kueue_wait: Option<OwnedCreateKueueWait<'a>>,
    ) -> BoxedReadinessFuture<'a, OwnedCreatePodProxyOutcome> {
        let options = match kueue_wait {
            Some(kueue_wait) => PreIpWaitOptions {
                handoff: None,
                kueue_timeout_action: KueueAdmissionTimeoutAction::DetectOwnedPod,
                refused_kueue_rvs: kueue_wait.refused_rvs,
                kueue_gate_timer: Some(kueue_wait.gate_timer),
            },
            None => PreIpWaitOptions {
                handoff: None,
                kueue_timeout_action: KueueAdmissionTimeoutAction::ObserveOnly,
                refused_kueue_rvs: None,
                kueue_gate_timer: None,
            },
        };
        Box::pin(self.wait_for_pod_proxy_reachable_unboxed(
            metric_identity,
            sandbox_id,
            target,
            phase,
            (data_plane_deadline, None),
            options,
        ))
    }

    async fn wait_for_pod_proxy_reachable_unboxed(
        &self,
        metric_identity: crate::metrics::sandbox::api::SandboxApiMetricIdentity,
        sandbox_id: SandboxId,
        target: PodProxyWaitTarget<'_>,
        phase: &'static str,
        (deadline, initial_candidate): (Instant, Option<(PodIp, PodIpSource)>),
        options: PreIpWaitOptions<'_>,
    ) -> Result<OwnedCreatePodProxyOutcome, SubstrateError> {
        let started_at = Instant::now();
        let mut connect_attempts = 0u64;
        let sandbox_id_string = sandbox_id.to_string();
        let handoff = PreIpHandoff::default();
        let ip_outcome = match initial_candidate {
            Some((pod_ip, source)) => PodIpWaitOutcome::Assigned(pod_ip, source),
            None => {
                // Register before checking the pod's IP so a cached or resolved IP
                // wins over a concurrent node refusal; wake uses its own watcher.
                let refusal =
                    (phase != "wake")
                        .then_some(target.pod_uid)
                        .flatten()
                        .map(|pod_uid| {
                            let fail_fast = pplx_space_env_vars::env_flag_var(
                                "SPACE_CREATE_FAIL_FAST_ON_NODE_REJECTION",
                                false,
                            );
                            (self.pod_sandbox_rejections.register(pod_uid), fail_fast)
                        });
                let ip_outcome = self
                    .wait_for_pod_ip_assignment(
                        metric_identity,
                        sandbox_id,
                        &target,
                        deadline,
                        refusal.as_ref(),
                        PreIpWaitOptions {
                            handoff: Some(&handoff),
                            ..options
                        },
                    )
                    .instrument(tracing::info_span!(
                        "substrate.k8s.wait_pod_ip",
                        phase = %phase,
                        sandbox_id = %sandbox_id,
                        pod_name = %target.pod_name,
                        namespace = %self.k8s.sandbox_namespace,
                    ))
                    .await?;
                drop(refusal);
                ip_outcome
            }
        };
        let (mut pod_ip, mut source) = match ip_outcome {
            PodIpWaitOutcome::Assigned(pod_ip, source) => (pod_ip, source),
            PodIpWaitOutcome::KueueAdmissionTimedOut(kt) => {
                return Ok(OwnedCreatePodProxyOutcome::KueueAdmissionTimedOut(kt));
            }
            PodIpWaitOutcome::TimedOut => {
                record_pod_proxy_wait_timeout(metric_identity, sandbox_id, started_at);
                // Pod never reached scheduled / IP-assigned in the window. No
                // node-mgr probe ran on this path, so the message names only
                // the phase that stalled; the create path's defer-cleanup
                // decision keys off the `Timeout` variant itself, not a
                // node-mgr label.
                let phase = WaitReadyTimeoutPhase::PodNeverReady;
                return Err(SubstrateError::Timeout {
                    message: format!(
                        "timed out waiting for sandbox pod to become ready (phase: {phase})"
                    ),
                    phase: Some(phase),
                });
            }
        };
        let mut state = PostIpProxyState::new(self, &target, (pod_ip, source), &handoff);
        state.recorded_wake_ip = initial_candidate.is_some();

        loop {
            connect_attempts += 1;
            let connect_started_at = Instant::now();
            let probe_target = PodProxyWaitTarget {
                pod_uid: target
                    .pod_uid
                    .or_else(|| state.deferred_pod_uid_for(pod_ip)),
                ..target
            };
            let serves = self
                .probe_pod_proxy(sandbox_id, pod_ip, source, &probe_target, deadline)
                .instrument(tracing::info_span!(
                    "substrate.k8s.connect_pod_proxy",
                    sandbox_id = %sandbox_id,
                    pod_ip = %pod_ip,
                    port = self.k8s.sandbox_proxy_port,
                    attempt = connect_attempts,
                ))
                .await
                && timeout_at(
                    deadline,
                    self.record_confirmed(sandbox_id, pod_ip, source, &target, &mut state),
                )
                .await
                .unwrap_or(Ok(false))?;
            if serves {
                record_pod_proxy_wait_ready(
                    metric_identity,
                    sandbox_id,
                    started_at,
                    connect_started_at,
                );
                return Ok(OwnedCreatePodProxyOutcome::Ready(
                    pod_ip,
                    Box::new(ExecutionBinding {
                        execution_object_id: target
                            .pod_uid
                            .map(ToOwned::to_owned)
                            .unwrap_or_else(|| sandbox_id_string.clone()),
                        runtime_endpoint: Self::endpoint_for_pod_ip(
                            pod_ip,
                            self.k8s.sandbox_proxy_port,
                        )?,
                        execution_generation: execution_generation_to_u64(target.generation)?,
                    }),
                ));
            }

            let prev = (pod_ip, source);
            while !state.is_execution_retired() && Instant::now() < deadline {
                if let Err(err) = self
                    .reresolve_post_ip_proxy_candidate(
                        sandbox_id, &target, deadline, started_at, &mut state,
                    )
                    .await
                    && Instant::now() < deadline
                {
                    return Err(err);
                }
                if state.is_execution_retired() {
                    break;
                }
                if let Some(current) = state.candidate
                    && current != prev
                {
                    (pod_ip, source) = current;
                    break;
                }
                tokio::time::sleep_until(
                    deadline.min(Instant::now() + start_wait_poll_interval(started_at)),
                )
                .await;
                if let Some(current) = state.candidate {
                    (pod_ip, source) = current;
                    break;
                }
            }

            if state.is_execution_retired() || Instant::now() >= deadline {
                record_pod_proxy_wait_timeout(metric_identity, sandbox_id, started_at);
                // Pod IP was assigned but no probe through it reached a node
                // serving this execution. Name the phase that stalled and let
                // the `Timeout` variant drive the defer-cleanup decision.
                let phase = WaitReadyTimeoutPhase::ProxyUnreachable;
                return Err(SubstrateError::Timeout {
                    message: format!(
                        "timed out waiting for sandbox pod proxy to become reachable \
                         (phase: {phase})"
                    ),
                    phase: Some(phase),
                });
            }
        }
    }

    /// Whether the node behind `pod_ip` answers that it serves `target`'s
    /// execution at that address, as [`serves_target`] compares it for
    /// `source`. The address forwards to its node's node-api, so a stale or
    /// reused address reaches a node that does not, or that reports another
    /// address for the execution's current network allocation.
    pub(super) async fn probe_pod_proxy(
        &self,
        sandbox_id: SandboxId,
        pod_ip: PodIp,
        source: PodIpSource,
        target: &PodProxyWaitTarget<'_>,
        deadline: Instant,
    ) -> bool {
        let timeout = START_WAIT_CONNECT_TIMEOUT.min(remaining_ready_window(deadline));
        let Some(mut client) =
            Self::pod_worker_client(pod_ip, self.k8s.sandbox_proxy_port, timeout).await
        else {
            return false;
        };
        node_sandboxes(&mut client, sandbox_id, timeout)
            .await
            .is_some_and(|sandboxes| serves_target(sandboxes, sandbox_id, target, pod_ip, source))
    }

    /// `pod_ip` when it is safe to act on as `target`'s runtime address: a
    /// kubelet-published address as it is, a node-reported one only once the
    /// node behind it affirms the execution (see [`Self::runtime_at`]).
    pub(super) async fn verified_runtime_pod_ip(
        &self,
        sandbox_id: SandboxId,
        (pod_ip, source): (PodIp, PodIpSource),
        target: &PodProxyWaitTarget<'_>,
    ) -> Result<Option<PodIp>, SubstrateError> {
        if source == PodIpSource::Published {
            return Ok(Some(pod_ip));
        }
        let mut client = Self::pod_worker_client(
            pod_ip,
            self.k8s.sandbox_proxy_port,
            START_WAIT_CONNECT_TIMEOUT,
        )
        .await
        .ok_or_else(|| SubstrateError::Failed {
            message: format!(
                "no node answered at the node-reported address {pod_ip} of sandbox {sandbox_id}"
            ),
        })?;
        Self::runtime_at(&mut client, sandbox_id, pod_ip, target).await
    }

    /// `pod_ip` when the worker behind `client` reports `target`'s execution,
    /// `None` when it reports the sandbox elsewhere or not at all (see
    /// [`runtime_answer`]). A worker that does not answer, or does not report
    /// enough to tell, is an error, so a teardown keeps the execution tracked
    /// for retry.
    pub(super) async fn runtime_at(
        client: &mut pplx_space_substrate::RuntimeClient,
        sandbox_id: SandboxId,
        pod_ip: PodIp,
        target: &PodProxyWaitTarget<'_>,
    ) -> Result<Option<PodIp>, SubstrateError> {
        let answer = node_sandboxes(client, sandbox_id, START_WAIT_CONNECT_TIMEOUT)
            .await
            .map(|sandboxes| runtime_answer(sandboxes, sandbox_id, target, pod_ip));
        match answer {
            Some(RuntimeAnswer::Serves) => Ok(Some(pod_ip)),
            Some(RuntimeAnswer::Elsewhere) => Ok(None),
            Some(RuntimeAnswer::Unconfirmed) | None => Err(SubstrateError::Failed {
                message: format!(
                    "the worker at {pod_ip} did not confirm sandbox {sandbox_id}'s runtime"
                ),
            }),
        }
    }

    pub(super) async fn ensure_active_execution_pod_proxy_reachable(
        &self,
        metric_identity: crate::metrics::sandbox::api::SandboxApiMetricIdentity,
        sandbox_id: SandboxId,
        // Forwarded to `wait_for_pod_proxy_reachable`; see its doc.
        phase_deadline: Instant,
    ) -> Result<(), SubstrateError> {
        let execution = self
            .store
            .active_execution_status(sandbox_id)
            .await?
            .ok_or_else(|| SubstrateError::Unavailable {
                message: "sandbox has no active Kubernetes execution".to_string(),
            })?;

        let pod_uid = execution.pod_uid.as_ref().map(PodUid::as_str);
        let initial_candidate = execution
            .pod_ip
            .as_deref()
            .and_then(|ip| PodIp::parse(ip).ok())
            .map(|ip| (ip, PodIpSource::Published));
        // Register only when unpopulated so a retained seal cannot preempt a valid IP probe.
        let sealed = pod_uid
            .filter(|_| initial_candidate.is_none())
            .map(|uid| self.pod_sandbox_rejections.register(uid));
        let target = PodProxyWaitTarget {
            pod_name: &execution.pod_name,
            pod_uid,
            generation: execution.generation,
        };
        let data_plane_deadline = Instant::now()
            .checked_add(self.k8s.create_data_plane_ready_timeout)
            .map_or(phase_deadline, |d| d.min(phase_deadline));
        let reachable = Box::pin(self.wait_for_pod_proxy_reachable_unboxed(
            metric_identity,
            sandbox_id,
            target,
            "wake",
            (data_plane_deadline, initial_candidate),
            PreIpWaitOptions::default(),
        ))
        .instrument(tracing::info_span!(
            "substrate.k8s.wait_wake_pod_proxy_reachable",
            sandbox_id = %sandbox_id,
            pod_name = %execution.pod_name,
            namespace = %self.k8s.sandbox_namespace,
        ));
        tokio::pin!(reachable);
        let node_said = tokio::select! {
            biased;
            reached = &mut reachable => return reached.map(drop),
            node_said = async {
                match &sealed {
                    Some(wait) => wait.sealed().await,
                    None => std::future::pending().await,
                }
            } => node_said,
        };
        // Ignore a retained refusal once kubelet has retried and assigned an IP,
        // or when the healthy reflector already shows a live same-name replacement
        // pod whose Postgres ownership update has not landed yet.
        let same_uid_with_ip = self
            .lookup_sandbox_pod(&execution.pod_name)
            .is_some_and(|pod| {
                execution
                    .pod_uid
                    .as_ref()
                    .is_none_or(|uid| pod.uid() == Some(uid.as_str()))
                    && assigned_pod_ip(&pod).ok().flatten().is_some()
            });
        let live_replacement = !same_uid_with_ip
            && execution.pod_uid.as_ref().is_some_and(|uid| {
                self.lookup_healthy_cached_pod(&execution.pod_name)
                    .is_some_and(|pod| {
                        pod.uid().is_some_and(|puid| puid != uid.as_str())
                            && !is_terminal_or_deleting(&pod)
                    })
            });
        if same_uid_with_ip || live_replacement {
            return reachable.await.map(drop);
        }
        // Read execution identity and home node drain state in one snapshot so
        // concurrent placement moves cannot misclassify a replacement node.
        match self
            .store
            .note_sealed_refusal_for_execution(
                sandbox_id,
                execution.generation,
                execution.pod_uid.as_ref().map(PodUid::as_str),
                &node_said,
            )
            .await?
        {
            Some(orphaned) => Err(sealed_wake_refusal(orphaned, &node_said)),
            None => Err(SubstrateError::Timeout {
                message: format!(
                    "sandbox {sandbox_id}'s execution pod {} is no longer active; retry",
                    execution.pod_name
                ),
                phase: None,
            }),
        }
    }
}

/// Identity of the execution pod a proxy-reachability wait targets. Groups
/// the execution-row fields so `wait_for_pod_proxy_reachable`'s signature
/// stays under clippy's `too_many_arguments` ceiling as knobs are added.
#[derive(Clone, Copy)]
pub(super) struct PodProxyWaitTarget<'a> {
    pub pod_name: &'a str,
    /// Pins readiness matching, node-reported IP racing, and the binding's
    /// `execution_object_id` when known; `None` only when the execution row
    /// has not recorded a pod UID yet (for example an unmaterialized join).
    pub pod_uid: Option<&'a str>,
    pub generation: i64,
}

/// Whether `sandboxes` show `target`'s execution served at `pod_ip`. For a
/// kubelet-published address, a field the node does not report (an older
/// node, or a sandbox manager that has restarted since the allocation) is not
/// compared. A node-reported address is confirmed only by a node that reports
/// the target's generation, Pod UID and that address.
fn serves_target(
    sandboxes: Vec<pplx_space_sbx_mgr_client::proto::SandboxInfo>,
    sandbox_id: SandboxId,
    target: &PodProxyWaitTarget<'_>,
    pod_ip: PodIp,
    source: PodIpSource,
) -> bool {
    let strict = source == PodIpSource::NodeReported;
    let matches = |compared: Option<bool>| compared.unwrap_or(!strict);
    let sandbox_id = sandbox_id.to_string();
    sandboxes.iter().any(|info| {
        info.sandbox_id == sandbox_id
            && matches(
                info.execution_generation
                    .map(|generation| generation == target.generation),
            )
            && match (target.pod_uid, info.pod_uid.as_deref()) {
                (Some(expected), Some(reported)) => expected == reported,
                _ => !strict,
            }
            && matches(
                info.external_address
                    .as_deref()
                    .map(|reported| PodIp::parse(reported).ok() == Some(pod_ip)),
            )
    })
}

/// `sandbox_id`'s entries as the worker behind `client` reports them, or
/// `None` when it does not answer within `wait`.
async fn node_sandboxes(
    client: &mut pplx_space_substrate::RuntimeClient,
    sandbox_id: SandboxId,
    wait: Duration,
) -> Option<Vec<pplx_space_sbx_mgr_client::proto::SandboxInfo>> {
    let state = timeout(
        wait,
        client.sandbox_state(pplx_space_sbx_mgr_client::proto::StateRequest {
            sandbox_ids: vec![sandbox_id.to_string()],
        }),
    )
    .await;
    match state {
        Ok(Ok(response)) => Some(response.into_inner().sandboxes),
        _ => None,
    }
}

/// What a worker's report says about `target`'s runtime there.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum RuntimeAnswer {
    /// The worker reports the target's generation and Pod UID, and `pod_ip`
    /// whenever it reports an address.
    Serves,
    /// The worker does not report the sandbox, or reports a different
    /// generation or Pod UID.
    Elsewhere,
    /// The worker reports the sandbox without its generation or Pod UID (an
    /// older node, or a sandbox manager that has restarted), or reports the
    /// target's execution at another address.
    Unconfirmed,
}

/// [`RuntimeAnswer`] for `sandboxes`. Unlike readiness ([`serves_target`]),
/// acting on a runtime that is there does not need its address reported: the
/// identity fields name the execution.
pub(super) fn runtime_answer(
    sandboxes: Vec<pplx_space_sbx_mgr_client::proto::SandboxInfo>,
    sandbox_id: SandboxId,
    target: &PodProxyWaitTarget<'_>,
    pod_ip: PodIp,
) -> RuntimeAnswer {
    let sandbox_id = sandbox_id.to_string();
    let Some(info) = sandboxes.iter().find(|info| info.sandbox_id == sandbox_id) else {
        return RuntimeAnswer::Elsewhere;
    };
    let identity_differs = info
        .execution_generation
        .is_some_and(|generation| generation != target.generation)
        || info
            .pod_uid
            .as_deref()
            .zip(target.pod_uid)
            .is_some_and(|(reported, expected)| reported != expected);
    let address_differs = info
        .external_address
        .as_deref()
        .is_some_and(|reported| PodIp::parse(reported).ok() != Some(pod_ip));
    let identified =
        info.execution_generation.is_some() && info.pod_uid.is_some() && target.pod_uid.is_some();
    if identity_differs {
        RuntimeAnswer::Elsewhere
    } else if identified && !address_differs {
        RuntimeAnswer::Serves
    } else {
        RuntimeAnswer::Unconfirmed
    }
}

impl PodProxyWaitTarget<'_> {
    /// Whether `pod` is the pod this wait binds: with a target UID, only the
    /// pod that has it.
    pub(super) fn names(&self, pod: &SandboxPodView) -> bool {
        self.pod_uid.is_none_or(|uid| pod.uid() == Some(uid))
    }
}

/// The address `sandboxes` report for `sandbox_id` while its pod is `pod_uid`.
fn node_reported_address(
    sandboxes: Vec<pplx_space_sbx_mgr_client::proto::SandboxInfo>,
    sandbox_id: SandboxId,
    generation: i64,
    pod_uid: &str,
) -> Option<PodIp> {
    let sandbox_id = sandbox_id.to_string();
    sandboxes
        .into_iter()
        .find(|info| {
            info.sandbox_id == sandbox_id
                && info.execution_generation == Some(generation)
                && info.pod_uid.as_deref() == Some(pod_uid)
        })
        .and_then(|info| PodIp::parse(info.external_address.as_deref()?).ok())
}

#[cfg(test)]
mod node_reported_address_tests {
    use super::*;
    use pplx_space_sbx_mgr_client::proto::SandboxInfo;

    fn info(sandbox_id: SandboxId, generation: i64, pod_uid: &str, pod_ip: &str) -> SandboxInfo {
        SandboxInfo {
            sandbox_id: sandbox_id.to_string(),
            execution_generation: Some(generation),
            pod_uid: Some(pod_uid.to_owned()),
            external_address: Some(pod_ip.to_owned()),
            ..Default::default()
        }
    }

    #[test]
    fn only_the_observed_executions_address_is_taken() {
        let sandbox_id = SandboxId::new();
        let other_sandbox = SandboxId::new();
        let reported = vec![
            info(other_sandbox, 1, "pod-a", "10.0.0.1"),
            info(sandbox_id, 1, "pod-old", "10.0.0.2"),
            info(sandbox_id, 1, "pod-a", "10.0.0.3"),
        ];
        let taken = |reported, generation, pod_uid| {
            node_reported_address(reported, sandbox_id, generation, pod_uid)
        };

        assert_eq!(
            taken(reported.clone(), 1, "pod-a"),
            Some(PodIp::parse("10.0.0.3").unwrap())
        );
        assert_eq!(taken(reported.clone(), 1, "pod-new"), None);
        assert_eq!(taken(reported, 2, "pod-a"), None);
        assert_eq!(
            taken(vec![info(sandbox_id, 1, "pod-a", "not-an-ip")], 1, "pod-a"),
            None
        );
    }
    /// The readiness probe accepts only a node serving the target execution
    /// at the probed address. For a kubelet-published address, fields an older
    /// node omits are not compared; a node-reported one needs them all.
    #[test]
    fn a_probe_accepts_only_the_target_served_at_its_address() {
        let sandbox_id = SandboxId::new();
        let probed = PodIp::parse("10.0.0.3").unwrap();
        let target = PodProxyWaitTarget {
            pod_name: "pod",
            pod_uid: Some("pod-a"),
            generation: 1,
        };
        let degraded = SandboxInfo {
            sandbox_id: sandbox_id.to_string(),
            ..Default::default()
        };
        for source in [PodIpSource::Published, PodIpSource::NodeReported] {
            let serves =
                |info: SandboxInfo| serves_target(vec![info], sandbox_id, &target, probed, source);
            assert!(serves(info(sandbox_id, 1, "pod-a", "10.0.0.3")));
            // A recreated runtime sandbox's node reports its new allocation.
            assert!(!serves(info(sandbox_id, 1, "pod-a", "10.0.0.4")));
            assert!(!serves(info(sandbox_id, 1, "pod-b", "10.0.0.3")));
            assert!(!serves(info(sandbox_id, 2, "pod-a", "10.0.0.3")));
            assert!(!serves(info(SandboxId::new(), 1, "pod-a", "10.0.0.3")));
            assert!(!serves_target(
                Vec::new(),
                sandbox_id,
                &target,
                probed,
                source
            ));
            assert_eq!(serves(degraded.clone()), source == PodIpSource::Published);
        }
    }

    /// A teardown acts on a runtime its worker names by identity, skips it
    /// only when the worker reports another execution, and does not read
    /// missing fields or a moved address as either.
    #[test]
    fn a_runtime_answer_skips_only_a_worker_that_reports_another_runtime() {
        let sandbox_id = SandboxId::new();
        let probed = PodIp::parse("10.0.0.3").unwrap();
        let target = PodProxyWaitTarget {
            pod_name: "pod",
            pod_uid: Some("pod-a"),
            generation: 1,
        };
        let answer = |info: SandboxInfo| runtime_answer(vec![info], sandbox_id, &target, probed);
        assert_eq!(
            answer(info(sandbox_id, 1, "pod-a", "10.0.0.3")),
            RuntimeAnswer::Serves
        );
        // A restarted sandbox manager no longer reports the address.
        let restarted = SandboxInfo {
            external_address: None,
            ..info(sandbox_id, 1, "pod-a", "10.0.0.3")
        };
        assert_eq!(answer(restarted), RuntimeAnswer::Serves);
        for elsewhere in [
            info(sandbox_id, 1, "pod-b", "10.0.0.3"),
            info(sandbox_id, 2, "pod-a", "10.0.0.3"),
            info(SandboxId::new(), 1, "pod-a", "10.0.0.3"),
        ] {
            assert_eq!(answer(elsewhere), RuntimeAnswer::Elsewhere);
        }
        // The target's execution at another address is still a runtime to
        // clean up, so the teardown waits for an address it can confirm.
        let moved = info(sandbox_id, 1, "pod-a", "10.0.0.4");
        let unidentified_moved = SandboxInfo {
            pod_uid: None,
            ..info(sandbox_id, 1, "pod-a", "10.0.0.4")
        };
        let degraded = SandboxInfo {
            sandbox_id: sandbox_id.to_string(),
            ..Default::default()
        };
        for unconfirmed in [moved, unidentified_moved, degraded] {
            assert_eq!(answer(unconfirmed), RuntimeAnswer::Unconfirmed);
        }
    }
}
