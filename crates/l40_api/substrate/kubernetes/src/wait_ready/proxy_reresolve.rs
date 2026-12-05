use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use tokio::time::{Instant, timeout_at};

use super::pod_ops::ReadinessFallback;
use super::store::PlacementRetryDisposition;
use super::{BoxedReadinessFuture, PodProxyWaitTarget, *};

const POST_IP_MAX_WAIT: Duration = Duration::from_millis(250);

fn pod_rv(pod: &SandboxPodView) -> Option<u64> {
    pod.resource_version()?.parse().ok()
}

pub(crate) type TermKey = (Option<String>, Option<String>);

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

    pub(crate) fn record_live_get(&self, rv: Option<u64>) {
        self.from_live_get.store(true, Ordering::Relaxed);
        self.has_live_rv.store(rv.is_some(), Ordering::Relaxed);
        self.live_rv.store(rv.unwrap_or(0), Ordering::Relaxed);
    }

    fn live_rv(&self) -> Option<Option<u64>> {
        self.from_live_get.load(Ordering::Relaxed).then(|| {
            self.has_live_rv
                .load(Ordering::Relaxed)
                .then(|| self.live_rv.load(Ordering::Relaxed))
        })
    }
}

#[derive(Default)]
pub(super) struct PostIpProxyState {
    pub(super) candidate: Option<(PodIp, PodIpSource)>,
    live_published: Option<(PodIp, Option<u64>)>,
    placed_node: Option<String>,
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
            .map(|rv| (ip, rv));
        Self {
            candidate: Some((ip, source)),
            live_published,
            placed_node: cached
                .as_deref()
                .and_then(assigned_pod_node_name)
                .map(str::to_owned),
            seen_in_store: cached.is_some(),
            checked_terminal: handoff.checked_term(),
            healthy_unseen_get_done: handoff.unseen_get_done(),
            had_unhealthy_watch: !healthy,
            ..Default::default()
        }
    }
}

fn is_transient_reresolve_error(err: &SubstrateError) -> bool {
    matches!(
        err,
        SubstrateError::Unavailable { .. }
            | SubstrateError::KubeApiUnavailable { .. }
            | SubstrateError::Timeout { .. }
    )
}

impl KubernetesSubstrate {
    async fn observe_alive_cached_pod_post_ip(
        &self,
        sandbox_id: SandboxId,
        target: &PodProxyWaitTarget<'_>,
        deadline: Instant,
        pod: &SandboxPodView,
        state: &mut PostIpProxyState,
    ) -> Result<(), SubstrateError> {
        state.verified_terminal_or_absent = false;
        state.checked_terminal = None;
        state.missing_checked_alive = false;
        state.terminal_retry_at = None;
        let pub_ip = assigned_pod_ip(pod)?;
        if let Some((live_ip, live_rv)) = state.live_published {
            let caught_up = match (live_rv, pod_rv(pod)) {
                (Some(lrv), Some(crv)) => crv >= lrv,
                _ => pub_ip == Some(live_ip),
            };
            if !caught_up {
                return Ok(());
            }
            state.live_published = None;
        }
        let settled = self.pod_reflector_watch_healthy();
        let node = assigned_pod_node_name(pod);
        let mut unpersisted_ts = None;
        let g = target.generation;
        if (settled || state.placed_node.is_none()) && state.placed_node.as_deref() != node {
            let mut place_fence = None;
            match timeout_at(deadline, self.store.active_execution_status(sandbox_id)).await {
                Ok(Ok(Some(row)))
                    if row.generation == target.generation
                        && pod.uid().is_some()
                        && row.pod_uid.as_ref().map(PodUid::as_str) == pod.uid()
                        && target.pod_uid.is_none_or(|u| Some(u) == pod.uid()) =>
                {
                    place_fence = Some((row.pod_uid.map(|u| u.to_string()), row.updated_at));
                }
                Ok(Ok(Some(row)))
                    if row.generation == target.generation
                        && row.pod_uid.is_none()
                        && row.state == ActiveExecutionState::Creating =>
                {
                    unpersisted_ts = Some(row.updated_at);
                }
                Ok(Ok(Some(r))) if r.generation == g && target.pod_uid.is_none() => return Ok(()),
                Ok(Ok(_)) => {
                    state.execution_retired = true;
                    state.verified_terminal_or_absent = true;
                    state.candidate = None;
                    return Ok(());
                }
                Ok(Err(err)) if !is_transient_reresolve_error(&err) => return Err(err),
                Ok(Err(_)) | Err(_) => return Ok(()),
            }
            if let Some((f_uid, f_ts)) = place_fence {
                let disp = PlacementRetryDisposition::RetryDuplicatesExecution;
                let ex = Some((target.generation, (f_uid.as_deref(), Some(f_ts)), pod.uid()));
                let fut = self.rem_exec_place(sandbox_id, pod, ex, disp);
                match timeout_at(deadline, fut).await {
                    Ok(Ok(Some(_))) => state.placed_node = node.map(str::to_owned),
                    Ok(Err(err)) if !is_transient_reresolve_error(&err) => return Err(err),
                    Ok(Ok(None)) | Ok(Err(_)) => {}
                    Err(_) => return Ok(()),
                }
            }
        }
        let Some(pub_ip) = pub_ip else {
            return Ok(());
        };
        let next = (pub_ip, PodIpSource::Published);
        if !self.pod_reflector_watch_healthy()
            || (state.candidate == Some(next) && unpersisted_ts.is_none())
        {
            return Ok(());
        }
        let (ip_str, cid) = (pub_ip.to_string(), pod.client_id());
        let (st, rc) = (&self.store, PlacementRetryDisposition::RetryConverges);
        let m = (pod.uid(), Some(ip_str.as_str()), None, cid.as_ref());
        let pm = |f| st.persist_pod_meta((sandbox_id, (g, f), m, (None, rc)));
        let f0 = unpersisted_ts.map_or((pod.uid(), None), |ts| (None, Some(ts)));
        let mut out = timeout_at(deadline, pm(f0)).await;
        if matches!(out, Ok(Ok(None))) {
            match timeout_at(deadline, st.active_execution_status(sandbox_id)).await {
                Ok(Ok(Some(r))) if r.generation == g => {
                    let same_u =
                        pod.uid().is_some() && r.pod_uid.as_ref().map(PodUid::as_str) == pod.uid();
                    let cr = r.pod_uid.is_none() && r.state == ActiveExecutionState::Creating;
                    if same_u && unpersisted_ts.is_some() {
                        out = timeout_at(deadline, pm((pod.uid(), None))).await;
                    } else if cr && unpersisted_ts != Some(r.updated_at) {
                        out = timeout_at(deadline, pm((None, Some(r.updated_at)))).await;
                    }
                    if matches!(out, Ok(Ok(None))) && target.pod_uid.is_none() {
                        return Ok(());
                    }
                }
                Ok(Ok(_)) => {}
                Ok(Err(e)) if !is_transient_reresolve_error(&e) => return Err(e),
                Ok(Err(_)) | Err(_) => return Ok(()),
            }
        }
        match out {
            Ok(Ok(Some(_))) => state.candidate = Some(next),
            Ok(Ok(None)) => {
                state.execution_retired = true;
                state.verified_terminal_or_absent = true;
                state.candidate = None;
            }
            Ok(Err(err)) if is_transient_reresolve_error(&err) => {
                tracing::warn!(%sandbox_id, generation = target.generation, %err, "failed to persist post-IP pod metadata");
            }
            Ok(Err(err)) => return Err(err),
            Err(_) => {}
        }
        Ok(())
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
    ) -> Result<
        Option<(
            bool,
            Option<Option<TermKey>>,
            Option<ReadinessFallbackPermit>,
        )>,
        SubstrateError,
    > {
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
                    && let Some(msg) = unbound_unschedulable_message(&pod)
                {
                    drop(held_permit);
                    return Err(SubstrateError::Unschedulable {
                        message: format!("sandbox pod is unschedulable: {msg}"),
                    });
                }
                if terminal_pod_phase(&pod).is_some() {
                    let key = pod_term_key(&pod);
                    if state.checked_terminal.as_ref() != Some(&key) {
                        unverified_term = Some(Some(key));
                    }
                } else {
                    if !degraded {
                        drop(held_permit.take());
                    }
                    self.observe_alive_cached_pod_post_ip(
                        sandbox_id, target, deadline, &pod, state,
                    )
                    .await?;
                    if !degraded || state.execution_retired {
                        state.next_degraded_check_at = None;
                        return Ok(None);
                    }
                }
            }
            _ if state.seen_in_store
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
                                    && (terminal_pod_phase(&p).is_none()
                                        || unbound_unschedulable_message(&p).is_some())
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
                .fallback_resolve_pod_ip_for_readiness(
                    sandbox_id,
                    target,
                    (deadline, true, unverified_term.is_some(), None),
                    &permit,
                    &observed,
                    (&mut state.fallback_since, &mut unseen_dispatched),
                )
                .await;
            drop(permit);
            if !state.seen_in_store && unseen_dispatched {
                state.healthy_unseen_get_done = true;
            }
            match res {
                Ok(ReadinessFallback::DeferredInGrace) => {
                    let _ = self.eval_post_ip_reflector(ctx, state, None).await?;
                    return Ok(());
                }
                Ok(fb @ (ReadinessFallback::Ip(..) | ReadinessFallback::PendingAlive)) => {
                    match unverified_term {
                        Some(Some(key)) => state.checked_terminal = Some(key),
                        Some(None) => state.missing_checked_alive = true,
                        None => {}
                    }
                    state.verified_terminal_or_absent = false;
                    state.terminal_retry_at = None;
                    if let ReadinessFallback::Ip(resolved, rv) = fb {
                        state.candidate = Some(resolved);
                        state.live_published =
                            (resolved.1 == PodIpSource::Published).then_some((resolved.0, rv));
                    }
                }
                Ok(ReadinessFallback::TerminalOrAbsent) => {
                    if let Some(Some(key)) = unverified_term {
                        state.checked_terminal = Some(key);
                    }
                    state.missing_checked_alive = true;
                    state.verified_terminal_or_absent = true;
                    state.terminal_retry_at = None;
                    state.candidate = None;
                }
                Err((e, clean)) if clean || !is_transient_reresolve_error(&e) => return Err(e),
                Ok(ReadinessFallback::TimedOut { .. }) | Err(_) => {
                    state.terminal_retry_at = unverified_term.is_some().then(retry_at);
                }
            }
            if let Some(pod) = observed.borrow().as_ref() {
                state.placed_node = assigned_pod_node_name(pod).map(str::to_owned);
            }
            if degraded {
                state.next_degraded_check_at = Some(retry_at());
            }
            Ok(())
        })
    }
}
