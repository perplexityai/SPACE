use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use tokio::time::{Instant, timeout_at};

use super::pod_ops::{ReadinessFallback, ReadinessPersistedState};
use super::store::PlacementRetryDisposition;
use super::{BoxedReadinessFuture, PodProxyWaitTarget, *};

const POST_IP_MAX_WAIT: Duration = Duration::from_millis(250);

fn pod_rv(pod: &SandboxPodView) -> Option<u64> {
    pod.resource_version()?.parse().ok()
}

pub(crate) type TermKey = (Option<String>, Option<String>);
type EvalReflectorOut = Option<(
    bool,
    Option<Option<TermKey>>,
    Option<ReadinessFallbackPermit>,
)>;

pub(crate) fn pod_term_key(p: &SandboxPodView) -> TermKey {
    (
        p.uid().map(str::to_owned),
        p.resource_version().map(str::to_owned),
    )
}

#[derive(Default)]
pub(crate) struct PreIpHandoff {
    unseen_get_done: AtomicBool,
    from_live_get: AtomicBool,
    has_live_rv: AtomicBool,
    live_rv: AtomicU64,
    checked_term: std::sync::Mutex<Option<TermKey>>,
    persisted: std::sync::Mutex<Option<ReadinessPersistedState>>,
    deferred_metadata: std::sync::Mutex<Option<super::DeferredPodMetadata>>,
}

impl PreIpHandoff {
    pub(crate) fn mark_unseen_get_done(&self) {
        self.unseen_get_done.store(true, Ordering::Relaxed);
    }
    pub(super) fn unseen_get_done(&self) -> bool {
        self.unseen_get_done.load(Ordering::Relaxed)
    }
    pub(crate) fn set_checked_term(&self, key: TermKey) {
        *self.checked_term.lock().unwrap_or_else(|e| e.into_inner()) = Some(key);
    }
    pub(super) fn checked_term(&self) -> Option<TermKey> {
        self.checked_term
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
    pub(crate) fn set_persisted(&self, state: ReadinessPersistedState) {
        *self.persisted.lock().unwrap_or_else(|e| e.into_inner()) = Some(state);
    }
    pub(super) fn persisted(&self) -> Option<ReadinessPersistedState> {
        self.persisted
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
    pub(crate) fn set_deferred_metadata(&self, deferred: Option<super::DeferredPodMetadata>) {
        *self
            .deferred_metadata
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = deferred;
    }
    pub(super) fn deferred_metadata(&self) -> Option<super::DeferredPodMetadata> {
        self.deferred_metadata
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
    pub(crate) fn record_live_get(&self, rv: Option<u64>) {
        self.live_rv.store(rv.unwrap_or(0), Ordering::Relaxed);
        self.has_live_rv.store(rv.is_some(), Ordering::Relaxed);
        self.from_live_get.store(true, Ordering::Release);
    }
    fn live_rv(&self) -> Option<Option<u64>> {
        self.from_live_get.load(Ordering::Acquire).then(|| {
            self.has_live_rv
                .load(Ordering::Relaxed)
                .then(|| self.live_rv.load(Ordering::Relaxed))
        })
    }
}

#[derive(Default)]
pub(super) struct PostIpProxyState {
    pub(super) candidate: Option<(PodIp, PodIpSource)>,
    live_published: Option<(Option<PodIp>, Option<u64>)>,
    placed_node: Option<String>,
    pub(super) tracked_uid: Option<String>,
    pub(super) recorded_wake_ip: bool,
    known_updated_at: Option<time::OffsetDateTime>,
    allows_placement: bool,
    deferred_metadata: Option<super::DeferredPodMetadata>,
    unconfirmed_cached_uid: Option<Option<String>>,
    seen_in_store: bool,
    execution_retired: bool,
    verified_terminal_or_absent: bool,
    checked_terminal: Option<TermKey>,
    missing_checked_alive: bool,
    terminal_retry_at: Option<Instant>,
    healthy_unseen_get_done: bool,
    had_unhealthy_watch: bool,
    fallback_since: Option<Instant>,
    next_degraded_check_at: Option<Instant>,
    next_ownership_recheck_at: Option<Instant>,
}

impl PostIpProxyState {
    pub(super) fn new(
        sub: &KubernetesSubstrate,
        target: &PodProxyWaitTarget<'_>,
        (ip, source): (PodIp, PodIpSource),
        handoff: &PreIpHandoff,
    ) -> Self {
        let cached = sub
            .lookup_sandbox_pod(target.pod_name)
            .filter(|p| target.names(p));
        let healthy = sub.pod_reflector_watch_healthy();
        let live_published = (source == PodIpSource::Published)
            .then(|| handoff.live_rv())
            .flatten()
            .map(|rv| (Some(ip), rv));
        let ps = handoff.persisted();
        let allows_placement = ps.as_ref().is_none_or(|s| s.3);
        let (placed_node, handoff_uid, known_updated_at) = match ps {
            Some(s) => (s.0, s.1, s.2),
            None => (None, None, None),
        };
        Self {
            candidate: Some((ip, source)),
            live_published,
            placed_node,
            tracked_uid: target.pod_uid.map(str::to_owned).or(handoff_uid),
            known_updated_at,
            allows_placement,
            deferred_metadata: handoff.deferred_metadata(),
            seen_in_store: cached.is_some(),
            checked_terminal: handoff.checked_term(),
            healthy_unseen_get_done: handoff.unseen_get_done(),
            had_unhealthy_watch: !healthy,
            ..Default::default()
        }
    }

    pub(super) fn mark_execution_retired(&mut self) {
        self.execution_retired = true;
        self.verified_terminal_or_absent = true;
        self.candidate = None;
        self.deferred_metadata = None;
    }

    pub(super) fn is_execution_retired(&self) -> bool {
        self.execution_retired
    }

    pub(super) fn clear_candidate(&mut self) {
        self.candidate = None;
        self.known_updated_at = None;
        self.deferred_metadata = None;
    }

    pub(super) fn deferred_pod_uid_for(&self, pod_ip: PodIp) -> Option<&str> {
        self.deferred_metadata
            .as_ref()
            .filter(|d| d.pod_ip == pod_ip)
            .and_then(|d| d.pod.uid())
    }

    pub(super) fn take_deferred_for(
        &mut self,
        pod_ip: PodIp,
    ) -> Option<super::DeferredPodMetadata> {
        if self
            .deferred_metadata
            .as_ref()
            .is_some_and(|d| d.pod_ip == pod_ip)
        {
            self.deferred_metadata.take()
        } else {
            None
        }
    }

    pub(super) fn restore_deferred(&mut self, deferred: super::DeferredPodMetadata) {
        self.deferred_metadata = Some(deferred);
    }

    pub(super) fn tracked_uid(&self) -> Option<&str> {
        self.tracked_uid.as_deref()
    }

    pub(super) fn apply_confirmed_row(
        &mut self,
        tracked_uid: Option<String>,
        placed_node: Option<String>,
        known_updated_at: Option<time::OffsetDateTime>,
        allows_placement: bool,
    ) {
        self.tracked_uid = tracked_uid;
        self.placed_node = placed_node;
        self.known_updated_at = known_updated_at;
        self.allows_placement = allows_placement;
    }

    fn clear_pending_reconfirm(&mut self) -> bool {
        self.checked_terminal = None;
        self.terminal_retry_at = None;
        self.unconfirmed_cached_uid = None;
        false
    }

    fn reset_for_replaced_pod(&mut self, uid: Option<String>, placed_node: Option<String>) {
        self.tracked_uid = uid;
        self.placed_node = placed_node;
        self.known_updated_at = None;
        self.candidate = None;
        self.live_published = None;
        self.deferred_metadata = None;
    }
}

pub(super) fn is_transient_reresolve_error(err: &SubstrateError) -> bool {
    match err {
        SubstrateError::Unavailable { .. }
        | SubstrateError::KubeApiUnavailable { .. }
        | SubstrateError::Timeout { .. }
        | SubstrateError::LockContention { .. } => true,
        SubstrateError::NodeTombstoned { message } => {
            message.contains("deferring its registration")
        }
        _ => false,
    }
}

impl KubernetesSubstrate {
    async fn observe_alive_cached_pod_post_ip(
        &self,
        sandbox_id: SandboxId,
        target: &PodProxyWaitTarget<'_>,
        deadline: Instant,
        pod: &std::sync::Arc<SandboxPodView>,
        state: &mut PostIpProxyState,
        held_permit: Option<&super::ReadinessFallbackPermit>,
    ) -> Result<bool, SubstrateError> {
        state.verified_terminal_or_absent = false;
        state.missing_checked_alive = false;
        let pub_ip = assigned_pod_ip(pod)?;
        if let Some((live_ip, live_rv)) = state.live_published {
            let caught_up = match (live_rv, pod_rv(pod)) {
                (Some(lrv), Some(crv)) => crv >= lrv,
                _ => pub_ip == live_ip,
            };
            if !caught_up {
                return Ok(state.clear_pending_reconfirm());
            }
            state.live_published = None;
        }
        if target.pod_uid.is_none() && pod.uid().is_none() {
            state.unconfirmed_cached_uid = Some(None);
            return Ok(true);
        }
        let settled = self.pod_reflector_watch_healthy();
        let generation = target.generation;
        let row_live = |r: &crate::store::ActiveExecutionStatusRow| {
            r.generation == generation
                && !crate::is_suspended_lifecycle(&r.lifecycle)
                && !r.records_stopped_runtime_upgrade
                && r.state != ActiveExecutionState::RecoveryFailed
        };
        if target.pod_uid.is_none() {
            if !settled {
                return Ok(state.clear_pending_reconfirm());
            }
            let Some(ip) = pub_ip else {
                if state
                    .candidate
                    .is_some_and(|(_, s)| s == PodIpSource::Published)
                {
                    state.candidate = None;
                    state.deferred_metadata = None;
                }
                return Ok(state.clear_pending_reconfirm());
            };
            let node = assigned_pod_node_name(pod);
            let need_place =
                state.allows_placement && node.is_some() && state.placed_node.as_deref() != node;
            let next = (ip, PodIpSource::Published);
            let same_candidate = !need_place
                && state.candidate == Some(next)
                && state.deferred_metadata.as_ref().map_or_else(
                    || state.tracked_uid.as_deref() == pod.uid(),
                    |d| d.pod_ip == ip && d.pod.uid() == pod.uid(),
                );
            if same_candidate {
                return Ok(state.clear_pending_reconfirm());
            }
            return match timeout_at(deadline, self.store.active_execution_status(sandbox_id)).await
            {
                Ok(Ok(Some(row))) if row_live(&row) => {
                    state.allows_placement =
                        crate::store::sandbox_allows_fenced_node_placement(&row.lifecycle);
                    if row.pod_uid.is_none() && row.state == ActiveExecutionState::Recovering {
                        let staged_matches = state.candidate == Some(next)
                            && state
                                .deferred_metadata
                                .as_ref()
                                .is_some_and(|d| d.pod_ip == ip && d.pod.uid() == pod.uid());
                        if !staged_matches {
                            state.reset_for_replaced_pod(None, row.placed_worker_node());
                        }
                        return Ok(state.clear_pending_reconfirm());
                    }
                    let row_uid = row.pod_uid.as_ref().map(PodUid::as_str);
                    let cand_ip = state
                        .candidate
                        .filter(|(_, s)| *s == PodIpSource::Published)
                        .map(|(cip, _)| cip);
                    let ip_agrees = row.pod_ip.as_deref().is_none_or(|rip| {
                        rip == ip.to_string() || cand_ip.is_some_and(|cip| rip == cip.to_string())
                    });
                    if row_uid != pod.uid() || !ip_agrees {
                        state.unconfirmed_cached_uid = Some(pod.uid().map(str::to_owned));
                        return Ok(true);
                    }
                    state.candidate = Some(next);
                    state.tracked_uid = pod.uid().map(str::to_owned);
                    state.placed_node = row.placed_worker_node();
                    state.known_updated_at = Some(row.updated_at);
                    state.deferred_metadata = Some(super::DeferredPodMetadata {
                        pod: std::sync::Arc::clone(pod),
                        pod_ip: ip,
                        observed_row_uid: row.pod_uid.map(|u| u.to_string()),
                        observed_row_updated_at: row.updated_at,
                        observed_row_recovering: row.state == ActiveExecutionState::Recovering,
                    });
                    Ok(state.clear_pending_reconfirm())
                }
                Ok(Ok(_)) => {
                    state.mark_execution_retired();
                    Ok(state.clear_pending_reconfirm())
                }
                Ok(Err(err)) if !is_transient_reresolve_error(&err) => Err(err),
                Ok(Err(_)) | Err(_) => Ok(false),
            };
        }
        let node = assigned_pod_node_name(pod);
        let need_place = settled
            && state.allows_placement
            && node.is_some()
            && state.placed_node.as_deref() != node;
        let ip_changed = settled
            && pub_ip.is_some_and(|ip| state.candidate != Some((ip, PodIpSource::Published)));
        let mut unpersisted_updated_at = None;
        if need_place || ip_changed || state.candidate.is_some() {
            let mut place_fence = None;
            match timeout_at(deadline, self.store.active_execution_status(sandbox_id)).await {
                Ok(Ok(Some(row)))
                    if row_live(&row)
                        && pod.uid().is_some()
                        && row.pod_uid.as_ref().map(PodUid::as_str) == pod.uid()
                        && target.pod_uid.is_none_or(|uid| Some(uid) == pod.uid()) =>
                {
                    state.allows_placement =
                        crate::store::sandbox_allows_fenced_node_placement(&row.lifecycle);
                    state.tracked_uid = pod.uid().map(str::to_owned);
                    state.placed_node = row.placed_worker_node();
                    let cand_ip = state
                        .candidate
                        .filter(|(_, s)| *s == PodIpSource::Published)
                        .map(|(ip, _)| ip);
                    let ip_agrees = row.pod_ip.as_deref().is_none_or(|rip| {
                        pub_ip.is_none_or(|ip| rip == ip.to_string())
                            || cand_ip.is_some_and(|ip| rip == ip.to_string())
                    });
                    if row.state == ActiveExecutionState::Recovering {
                        if !ip_agrees {
                            state.unconfirmed_cached_uid = Some(pod.uid().map(str::to_owned));
                            return Ok(true);
                        }
                        state.known_updated_at = Some(row.updated_at);
                        if settled && let Some(ip) = pub_ip {
                            state.candidate = Some((ip, PodIpSource::Published));
                            state.deferred_metadata = Some(super::DeferredPodMetadata {
                                pod: std::sync::Arc::clone(pod),
                                pod_ip: ip,
                                observed_row_uid: row.pod_uid.map(|u| u.to_string()),
                                observed_row_updated_at: row.updated_at,
                                observed_row_recovering: row.state
                                    == ActiveExecutionState::Recovering,
                            });
                        } else if settled
                            && state
                                .candidate
                                .is_some_and(|(_, s)| s == PodIpSource::Published)
                        {
                            state.candidate = None;
                            state.deferred_metadata = None;
                        }
                        return Ok(state.clear_pending_reconfirm());
                    }
                    if ip_agrees {
                        state.known_updated_at = Some(row.updated_at);
                        if state.allows_placement
                            && state.placed_node.as_deref() != node
                            && need_place
                        {
                            place_fence =
                                Some((row.pod_uid.map(|u| u.to_string()), row.updated_at));
                        }
                    } else {
                        state.known_updated_at = None;
                    }
                }
                Ok(Ok(Some(row)))
                    if row_live(&row)
                        && target.pod_uid.is_some()
                        && row.pod_uid.is_none()
                        && row.state == ActiveExecutionState::Creating =>
                {
                    state.allows_placement =
                        crate::store::sandbox_allows_fenced_node_placement(&row.lifecycle);
                    unpersisted_updated_at = Some(row.updated_at);
                    if state.allows_placement && need_place && pod.uid().is_some() {
                        place_fence = Some((None, row.updated_at));
                    }
                }
                Ok(Ok(Some(row))) if row_live(&row) && target.pod_uid.is_none() => {
                    state.allows_placement =
                        crate::store::sandbox_allows_fenced_node_placement(&row.lifecycle);
                    if row.pod_uid.is_none() && state.tracked_uid.is_some() {
                        state.reset_for_replaced_pod(None, row.placed_worker_node());
                    }
                    if row.pod_uid.is_none() && row.state == ActiveExecutionState::Recovering {
                        return Ok(state.clear_pending_reconfirm());
                    }
                    state.unconfirmed_cached_uid = Some(pod.uid().map(str::to_owned));
                    return Ok(true);
                }
                Ok(Ok(_)) => {
                    state.execution_retired = true;
                    state.verified_terminal_or_absent = true;
                    state.candidate = None;
                    return Ok(state.clear_pending_reconfirm());
                }
                Ok(Err(err)) if !is_transient_reresolve_error(&err) => return Err(err),
                Ok(Err(_)) | Err(_) => return Ok(false),
            }
            let will_persist_ip = pub_ip.is_some_and(|ip| {
                self.pod_reflector_watch_healthy()
                    && (state.candidate != Some((ip, PodIpSource::Published))
                        || state.tracked_uid.as_deref() != pod.uid()
                        || unpersisted_updated_at.is_some())
            });
            if !will_persist_ip
                && self.pod_reflector_watch_healthy()
                && let Some((fence_uid, fence_ts)) = place_fence
            {
                let fence = super::ExpectedPodFence(fence_uid.as_deref(), Some(fence_ts));
                let expected = Some(super::ExpectedExecutionPod(generation, fence, pod.uid()));
                let fut = self.remember_fenced_pod_node_placement(
                    sandbox_id,
                    pod,
                    expected,
                    PlacementRetryDisposition::RetryConverges,
                );
                match timeout_at(deadline, fut).await {
                    Ok(Ok(Some(_))) => {
                        state.placed_node = node.map(str::to_owned);
                        state.known_updated_at = None;
                        if fence_uid.is_none() {
                            state.tracked_uid = pod.uid().map(str::to_owned);
                            unpersisted_updated_at = None;
                        }
                    }
                    Ok(Err(err)) if !is_transient_reresolve_error(&err) => return Err(err),
                    Ok(Ok(None)) | Ok(Err(_)) => state.known_updated_at = None,
                    Err(_) => return Ok(false),
                }
            }
        }
        let Some(pub_ip) = pub_ip else {
            if self.pod_reflector_watch_healthy()
                && state
                    .candidate
                    .is_some_and(|(_, s)| s == PodIpSource::Published)
            {
                state.candidate = None;
                state.deferred_metadata = None;
            }
            return Ok(state.clear_pending_reconfirm());
        };
        let mut next = (pub_ip, PodIpSource::Published);
        if !self.pod_reflector_watch_healthy()
            || (state.candidate == Some(next)
                && state.tracked_uid.as_deref() == pod.uid()
                && unpersisted_updated_at.is_none())
        {
            return Ok(state.clear_pending_reconfirm());
        }
        let mut ip_str = pub_ip.to_string();
        let mut owned_node = node.map(str::to_owned);
        let place_worker =
            state.allows_placement && node.is_some() && state.placed_node.as_deref() != node;
        let persist_at =
            async |p: &SandboxPodView, ip_s: &str, pw: bool, pod_uid: Option<&str>, updated_at| {
                let fence = super::ExpectedPodFence(pod_uid, updated_at);
                let fut = self.remember_fenced_pod_metadata(
                    sandbox_id,
                    (generation, fence),
                    (p, Some(ip_s)),
                    (pw, PlacementRetryDisposition::RetryConverges),
                );
                timeout_at(deadline, fut).await
            };
        let (init_uid, init_ts) = match unpersisted_updated_at {
            Some(ts) => (None, Some(ts)),
            None => (pod.uid(), state.known_updated_at),
        };
        let mut fresh_pod = None;
        let mut outcome = persist_at(pod, &ip_str, place_worker, init_uid, init_ts).await;
        if matches!(outcome, Ok(Ok((None, _)))) {
            state.known_updated_at = None;
            match timeout_at(deadline, self.store.active_execution_status(sandbox_id)).await {
                Ok(Ok(Some(row))) if row_live(&row) => {
                    state.allows_placement =
                        crate::store::sandbox_allows_fenced_node_placement(&row.lifecycle);
                    let same_uid = pod.uid().is_some()
                        && row.pod_uid.as_ref().map(PodUid::as_str) == pod.uid();
                    let still_creating =
                        row.pod_uid.is_none() && row.state == ActiveExecutionState::Creating;
                    let ip_differs = row.pod_ip.as_deref().is_some_and(|rip| rip != ip_str);
                    let need_fresh = (same_uid && ip_differs)
                        || (still_creating && unpersisted_updated_at != Some(row.updated_at));
                    let can_retry = if need_fresh {
                        let r = self
                            .confirm_live_pod(target.pod_name, pod.uid(), deadline, held_permit)
                            .await;
                        match r.or_else(|e| {
                            is_transient_reresolve_error(&e).then_some(None).ok_or(e)
                        })? {
                            Some(Some(fp)) => {
                                let Some(fip) = super::assigned_pod_ip(&fp)? else {
                                    if state
                                        .candidate
                                        .is_some_and(|(_, s)| s == PodIpSource::Published)
                                    {
                                        state.candidate = None;
                                    }
                                    state.live_published = Some((None, pod_rv(&fp)));
                                    return Ok(state.clear_pending_reconfirm());
                                };
                                next = (fip, PodIpSource::Published);
                                ip_str = fip.to_string();
                                owned_node = super::assigned_pod_node_name(&fp).map(str::to_owned);
                                fresh_pod = Some(fp);
                                true
                            }
                            Some(None) => {
                                state.candidate = None;
                                state.unconfirmed_cached_uid = Some(pod.uid().map(str::to_owned));
                                return Ok(true);
                            }
                            None => return Ok(false),
                        }
                    } else {
                        same_uid
                    };
                    if can_retry {
                        if super::should_defer_pre_probe_metadata(
                            target,
                            row.state == ActiveExecutionState::Recovering,
                        ) {
                            let deferred_pod = fresh_pod
                                .as_ref()
                                .map_or_else(|| std::sync::Arc::clone(pod), std::sync::Arc::clone);
                            if let Some(fp) = fresh_pod.as_deref() {
                                state.live_published = Some((Some(next.0), pod_rv(fp)));
                            }
                            state.candidate = Some(next);
                            state.tracked_uid = deferred_pod.uid().map(str::to_owned);
                            state.placed_node = row.placed_worker_node();
                            state.known_updated_at = Some(row.updated_at);
                            state.deferred_metadata = Some(super::DeferredPodMetadata {
                                pod: deferred_pod,
                                pod_ip: next.0,
                                observed_row_uid: row.pod_uid.map(|u| u.to_string()),
                                observed_row_updated_at: row.updated_at,
                                observed_row_recovering: row.state
                                    == ActiveExecutionState::Recovering,
                            });
                            return Ok(state.clear_pending_reconfirm());
                        }
                        let p_ref = fresh_pod.as_deref().unwrap_or(pod);
                        let p_node = super::assigned_pod_node_name(p_ref);
                        let pw = state.allows_placement
                            && p_node.is_some()
                            && row.placed_worker_node().as_deref() != p_node;
                        outcome = persist_at(
                            p_ref,
                            &ip_str,
                            pw,
                            same_uid.then(|| p_ref.uid()).flatten(),
                            Some(row.updated_at),
                        )
                        .await;
                    }
                    if matches!(outcome, Ok(Ok((None, _)))) {
                        if same_uid
                            || still_creating
                            || (target.pod_uid.is_none()
                                && row.pod_uid.is_none()
                                && row.state == ActiveExecutionState::Recovering)
                        {
                            return Ok(state.clear_pending_reconfirm());
                        }
                        if target.pod_uid.is_none() {
                            state.unconfirmed_cached_uid = Some(pod.uid().map(str::to_owned));
                            return Ok(true);
                        }
                    }
                }
                Ok(Ok(_)) => {}
                Ok(Err(err)) if !is_transient_reresolve_error(&err) => return Err(err),
                Ok(Err(_)) | Err(_) => return Ok(false),
            }
        }
        state.clear_pending_reconfirm();
        match outcome {
            Ok(Ok((Some((_, placed)), rejected))) => {
                state.candidate = Some(next);
                if let Some(fp) = fresh_pod.as_deref() {
                    state.live_published = Some((Some(next.0), pod_rv(fp)));
                }
                state.tracked_uid = pod.uid().map(str::to_owned);
                state.known_updated_at = None;
                if rejected {
                    state.allows_placement = false;
                }
                if placed.is_some() {
                    state.placed_node = owned_node;
                }
            }
            Ok(Ok((None, _))) => {
                state.execution_retired = true;
                state.verified_terminal_or_absent = true;
                state.candidate = None;
            }
            Ok(Err(err)) if is_transient_reresolve_error(&err) => {
                tracing::warn!(%sandbox_id, generation, %err, "failed to persist post-IP pod metadata");
            }
            Ok(Err(err)) => return Err(err),
            Err(_) => {}
        }
        Ok(false)
    }

    async fn eval_post_ip_reflector<'a>(
        &'a self,
        (sandbox_id, target, deadline, started_at): (
            SandboxId,
            &'a PodProxyWaitTarget<'a>,
            Instant,
            Instant,
        ),
        state: &'a mut PostIpProxyState,
        mut held_permit: Option<ReadinessFallbackPermit>,
    ) -> Result<EvalReflectorOut, SubstrateError> {
        let now = Instant::now();
        if now >= deadline || state.execution_retired {
            return Ok(None);
        }
        let was_unhealthy = state.had_unhealthy_watch;
        let deg_at = self.pod_reflector_degrade_at(now, false, &mut state.fallback_since);
        state.had_unhealthy_watch = deg_at.is_some();
        if was_unhealthy && !state.had_unhealthy_watch {
            state.checked_terminal = None;
            state.missing_checked_alive = false;
            state.terminal_retry_at = None;
        }
        let degraded = deg_at.is_some_and(|due| now >= due);
        let mut unverified_term = None;

        match self.lookup_sandbox_pod(target.pod_name) {
            Some(pod) if target.names(&pod) => {
                state.seen_in_store = true;
                state.missing_checked_alive = false;
                let fresh = state
                    .live_published
                    .is_none_or(|(_, lrv)| lrv.zip(pod_rv(&pod)).is_some_and(|(l, c)| c >= l));
                if self.pod_reflector_watch_healthy()
                    && fresh
                    && target.pod_uid.is_some()
                    && let Some(msg) = unbound_unschedulable_message(&pod)
                {
                    drop(held_permit);
                    return Err(SubstrateError::Unschedulable {
                        message: format!("sandbox pod is unschedulable: {msg}"),
                    });
                }
                if super::is_terminal_or_deleting(&pod)
                    || (target.pod_uid.is_none() && unbound_unschedulable_message(&pod).is_some())
                {
                    let key = pod_term_key(&pod);
                    if state.checked_terminal.as_ref() != Some(&key) {
                        unverified_term = Some(Some(key));
                    }
                } else {
                    state.next_ownership_recheck_at = None;
                    if !degraded
                        && target.pod_uid.is_some()
                        && state.unconfirmed_cached_uid.is_none()
                    {
                        drop(held_permit.take());
                    }
                    let needs_reconfirm = self
                        .observe_alive_cached_pod_post_ip(
                            sandbox_id,
                            target,
                            deadline,
                            &pod,
                            state,
                            held_permit.as_ref(),
                        )
                        .await?;
                    if needs_reconfirm {
                        let key = pod_term_key(&pod);
                        if state.checked_terminal.as_ref() != Some(&key) {
                            unverified_term = Some(Some(key));
                        }
                    } else {
                        if !degraded {
                            drop(held_permit.take());
                        }
                        if !degraded || state.execution_retired {
                            state.next_degraded_check_at = None;
                            return Ok(None);
                        }
                    }
                }
            }
            pod if (state.seen_in_store || (target.pod_uid.is_some() && pod.is_some()))
                && !state.verified_terminal_or_absent
                && !state.missing_checked_alive =>
            {
                unverified_term = Some(None);
            }
            _ => {}
        }

        let term_due =
            unverified_term.is_some() && state.terminal_retry_at.is_none_or(|due| now >= due);
        let unseen_due = deg_at.is_none()
            && !state.seen_in_store
            && !state.healthy_unseen_get_done
            && now >= started_at + self.budgets.readiness_unseen_pod_fallback;
        let deg_due = degraded && state.next_degraded_check_at.is_none_or(|due| now >= due);
        if target.pod_uid.is_some()
            && state
                .next_ownership_recheck_at
                .is_some_and(|due| now >= due)
        {
            if let Ok(Ok(snap)) = timeout_at(
                deadline,
                self.live_execution_snapshot(sandbox_id, target.generation),
            )
            .await
                && snapshot_matches_target(target, &snap).is_none()
            {
                drop(held_permit.take());
                state.mark_execution_retired();
                state.next_ownership_recheck_at = None;
                return Ok(None);
            }
            state.next_ownership_recheck_at =
                Some(deadline.min(Instant::now() + start_wait_poll_interval(started_at)));
        }
        if !term_due
            && (state.verified_terminal_or_absent || !if degraded { deg_due } else { unseen_due })
        {
            return Ok(None);
        }
        Ok(Some((degraded, unverified_term, held_permit)))
    }

    pub(super) fn reresolve_post_ip_proxy_candidate<'a>(
        &'a self,
        sandbox_id: SandboxId,
        target: &'a PodProxyWaitTarget<'a>,
        deadline: Instant,
        started_at: Instant,
        state: &'a mut PostIpProxyState,
    ) -> BoxedReadinessFuture<'a, ()> {
        Box::pin(async move {
            if state.recorded_wake_ip {
                // Populated-IP wake stays read-only before activation reconciliation:
                // verify the recorded owner still holds the probed IP without deleting pods
                // or publishing live-pod metadata.
                let expected_ip = state.candidate.map(|(ip, _)| ip.to_string());
                match timeout_at(deadline, self.store.active_execution_status(sandbox_id)).await {
                    Ok(Ok(Some(row)))
                        if super::confirm::is_live_execution_row(&row, target.generation)
                            && super::confirm::target_uid_matches_row(&row, target)
                            && row.pod_ip == expected_ip => {}
                    Ok(Ok(_)) => state.mark_execution_retired(),
                    Ok(Err(err)) if !is_transient_reresolve_error(&err) => return Err(err),
                    Ok(Err(_)) | Err(_) => {}
                }
                return Ok(());
            }
            let ctx = (sandbox_id, target, deadline, started_at);
            let Some((_, pre_term, _)) = self.eval_post_ip_reflector(ctx, state, None).await?
            else {
                return Ok(());
            };

            let gate_dl = deadline.min(Instant::now() + POST_IP_MAX_WAIT);
            let mut rx = self.pod_events.subscribe();
            let mut closed = self.pod_events.is_closed();
            let permit = self
                .acquire_readiness_fallback_permit(
                    target.pod_name,
                    gate_dl,
                    &mut rx,
                    &mut closed,
                    |_| {
                        let now = Instant::now();
                        let deg_at =
                            self.pod_reflector_degrade_at(now, false, &mut state.fallback_since);
                        let alive_cached = deg_at.is_none()
                            && self.lookup_sandbox_pod(target.pod_name).is_some_and(|p| {
                                target.names(&p)
                                    && !state
                                        .unconfirmed_cached_uid
                                        .as_ref()
                                        .is_some_and(|u| u.as_deref() == p.uid())
                                    && ((!super::is_terminal_or_deleting(&p)
                                        && (target.pod_uid.is_some()
                                            || unbound_unschedulable_message(&p).is_none()))
                                        || (target.pod_uid.is_some()
                                            && unbound_unschedulable_message(&p).is_some()))
                            });
                        alive_cached || (pre_term.is_none() && deg_at.is_some_and(|due| now < due))
                    },
                )
                .await
                .ok()
                .flatten();
            let Some(permit) = permit else {
                let _ = self.eval_post_ip_reflector(ctx, state, None).await?;
                return Ok(());
            };
            let Some((degraded, unverified_term, Some(permit))) = self
                .eval_post_ip_reflector(ctx, state, Some(permit))
                .await?
            else {
                return Ok(());
            };
            let (observed, _) = tokio::sync::watch::channel(None);
            let retry_at = || deadline.min(Instant::now() + start_wait_poll_interval(started_at));
            let mut unseen_dispatched = false;
            let res = self
                .fallback_resolve_pod_ip_for_readiness_owned(
                    sandbox_id,
                    target,
                    crate::pod_ops::ReadinessFallbackLookup {
                        deadline,
                        bypass_settled_cache: true,
                        for_terminal_or_absent: unverified_term.is_some(),
                        skipped_cached: None,
                        refused_kueue_rvs: None,
                    },
                    permit,
                    &observed,
                    (&mut state.fallback_since, &mut unseen_dispatched),
                )
                .await;
            if !state.seen_in_store && unseen_dispatched {
                state.healthy_unseen_get_done = true;
            }
            match res {
                Ok((ReadinessFallback::DeferredInGrace, _, _)) => {
                    let _ = self.eval_post_ip_reflector(ctx, state, None).await?;
                    return Ok(());
                }
                Ok((
                    fb @ (ReadinessFallback::Ip(..) | ReadinessFallback::PendingAlive { .. }),
                    persisted_state,
                    deferred_metadata,
                )) => {
                    let term_unconfirmed = unverified_term.is_some() && persisted_state.is_none();
                    match unverified_term {
                        Some(Some(key)) => state.checked_terminal = Some(key),
                        Some(None) => state.missing_checked_alive = true,
                        None => {}
                    }
                    state.unconfirmed_cached_uid = None;
                    state.verified_terminal_or_absent = false;
                    state.next_ownership_recheck_at = match fb {
                        ReadinessFallback::PendingAlive {
                            observe_only_absent_or_terminal: true,
                            ..
                        } if target.pod_uid.is_some() => Some(retry_at()),
                        _ => None,
                    };
                    state.terminal_retry_at = None;
                    let prev_uid = state.tracked_uid.clone();
                    if let Some(ReadinessPersistedState(pn, tu, ku, ap)) = persisted_state {
                        (state.placed_node, state.tracked_uid) = (pn, tu);
                        (state.known_updated_at, state.allows_placement) = (ku, ap);
                    }
                    match fb {
                        ReadinessFallback::Ip(resolved, rv) => {
                            let fence_changed = state
                                .deferred_metadata
                                .as_ref()
                                .zip(deferred_metadata.as_ref())
                                .is_some_and(|(prev, next)| {
                                    prev.pod.uid() == next.pod.uid()
                                        && (prev.observed_row_uid != next.observed_row_uid
                                            || prev.observed_row_updated_at
                                                != next.observed_row_updated_at)
                                });
                            let unrecorded_rec = target.pod_uid.is_none()
                                && deferred_metadata.as_ref().is_some_and(|d| {
                                    d.observed_row_uid.is_none() && d.observed_row_recovering
                                });
                            let matches_staged = !fence_changed
                                && state.candidate == Some(resolved)
                                && state.deferred_metadata.as_ref().is_some_and(|prev| {
                                    prev.pod.uid()
                                        == deferred_metadata.as_ref().and_then(|d| d.pod.uid())
                                });
                            if fence_changed || (unrecorded_rec && !matches_staged) {
                                state.clear_candidate();
                                state.live_published = None;
                            } else {
                                state.candidate = Some(resolved);
                                state.deferred_metadata = deferred_metadata;
                                state.live_published = (resolved.1 == PodIpSource::Published)
                                    .then_some((Some(resolved.0), rv));
                            }
                        }
                        ReadinessFallback::PendingAlive { .. }
                            if term_unconfirmed
                                || (prev_uid.is_some() && state.tracked_uid != prev_uid)
                                || state
                                    .candidate
                                    .is_some_and(|(_, s)| s == PodIpSource::Published) =>
                        {
                            state.candidate = None;
                            state.deferred_metadata = None;
                            state.live_published = None;
                        }
                        _ => {}
                    }
                }
                Ok((ReadinessFallback::TerminalOrAbsent, _, _)) => {
                    if let Some(Some(key)) = unverified_term {
                        state.checked_terminal = Some(key);
                    }
                    state.unconfirmed_cached_uid = None;
                    state.missing_checked_alive = true;
                    state.verified_terminal_or_absent = true;
                    state.terminal_retry_at = None;
                    state.candidate = None;
                    state.deferred_metadata = None;
                    if target.pod_uid.is_some() {
                        if let Ok(Ok(snap)) = timeout_at(
                            deadline,
                            self.live_execution_snapshot(sandbox_id, target.generation),
                        )
                        .await
                            && snapshot_matches_target(target, &snap).is_none()
                        {
                            state.mark_execution_retired();
                            state.next_ownership_recheck_at = None;
                        } else {
                            state.next_ownership_recheck_at = Some(retry_at());
                        }
                    }
                }
                Err((e, clean)) if clean || !is_transient_reresolve_error(&e) => return Err(e),
                Ok((ReadinessFallback::TimedOut { .. }, _, _)) | Err(_) => {
                    state.terminal_retry_at = unverified_term.is_some().then(retry_at);
                }
            }
            if degraded {
                state.next_degraded_check_at = Some(retry_at());
            }
            Ok(())
        })
    }
}
