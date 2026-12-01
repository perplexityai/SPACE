//! Reflector-maintained index of unscheduled sandbox pods waiting on
//! `kube-scheduler`, read in O(1) by cold-create cluster admission.
//!
//! A sandbox pod counts while it's neither terminal (`Succeeded` / `Failed`)
//! nor deleting (`deletionTimestamp` set), its `spec.nodeName` is unset or
//! empty, its `spec.schedulingGates` is empty, and `kube-scheduler` hasn't
//! already evaluated it and marked `PodScheduled=False, reason=Unschedulable`.
//! Every `space-api`-managed pod in the sandbox namespace (`OnDemand`,
//! `Restore`, `Pooled`) shares one `kube-scheduler` active queue, so unassessed
//! pods across all three roles reflect the true scheduling backlog cold creates
//! contend with; pods held outside the scheduler by `schedulingGates` or
//! already parked in `unschedulablePods` (for instance a warm-pool refill
//! waiting on autoscaler scale-up in a constrained pool, or a pinned restore
//! waiting on its source node) aren't unevaluated queue backlog and don't trip
//! the circuit breaker across healthy pools.
//!
//! Keyed by pod name (the reflector watch is scoped to one namespace), updated
//! idempotently on `Apply` / `Delete`, and swapped in whole on `InitDone` so an
//! in-progress re-list never exposes a partial count.
//!
//! Freshness tracks both explicit watch errors (`watch_failing_since`) and
//! silent watch stalls (`last_confirmed_at`):
//!
//! - `mark_watch_error`, `Event::Init`, and failed background reconfirmations
//!   set `watch_failing_since` via `get_or_insert`, preserving the original
//!   stall timestamp across repeated failed `LIST` retries;
//! - `kube-runtime` waits nearly five minutes before timing out an idle watch
//!   and reconnects internally without emitting `Event::Init` or `Err`. While
//!   the circuit breaker is configured and `live` is at or above that ceiling
//!   with the watch stream silent, the reflector loop reconfirms unbound
//!   sandbox pods every [`UNSCHEDULED_POD_RECONFIRM_INTERVAL`], and
//!   [`UnscheduledPods`] ages any at-or-above-ceiling count left unconfirmed
//!   for at least [`UNSCHEDULED_POD_CONFIRMATION_TTL`] into
//!   [`UnscheduledPodBacklog::Stale`] from `last_confirmed_at`.
//!
//! Cold-create admission uses `(last_count, stale_for)` to price both failure
//! modes: hold an active backlog rejection across brief apiserver brownouts,
//! and fail open once `stale_for` exceeds the configured stale-hold window or
//! when the last snapshot was healthy.

use std::{
    collections::HashSet,
    num::NonZeroU64,
    sync::{Arc, PoisonError, RwLock},
    time::Duration,
};

use kube::runtime::watcher;
use tokio::{sync::Notify, time::Instant};

use super::sandbox_pod_view::SandboxPodView;
use crate::controllers::substrate::{UnscheduledPodBacklog, UnscheduledPodBacklogUnknown};

/// Cadence at which `pod_reflector` reconfirms unbound sandbox pods while the
/// watch stream is silent and the backlog is at or above the configured trip
/// ceiling.
pub(super) const UNSCHEDULED_POD_RECONFIRM_INTERVAL: Duration = Duration::from_secs(5);

/// Maximum age of an unconfirmed at-or-above-ceiling observation before
/// [`UnscheduledPods`] degrades `Fresh(count)` to `Stale { last_count, stale_for }`
/// even when no explicit watch error has surfaced yet.
pub(super) const UNSCHEDULED_POD_CONFIRMATION_TTL: Duration = Duration::from_secs(10);

#[derive(Clone, Default)]
pub(super) struct UnscheduledPods {
    state: Arc<RwLock<UnscheduledPodsState>>,
    reconfirm_notify: Arc<Notify>,
}

#[derive(Default)]
struct UnscheduledPodsState {
    live: UnscheduledPodIndex,
    rebuilding: Option<UnscheduledPodIndex>,
    rebuilding_max_rv: Option<NonZeroU64>,
    /// Highest numeric pod or `PodList` `resourceVersion` incorporated into
    /// `live` since the latest `InitDone`.
    max_seen_rv: Option<NonZeroU64>,
    /// Collection `resourceVersion` watermark established by the latest
    /// background `reconfirm` (`None` until a `reconfirm` runs, and cleared on
    /// `InitDone`). Watch `Apply` / `Delete` events below this watermark were
    /// superseded by the `LIST` snapshot and are ignored.
    reconfirmed_rv: Option<NonZeroU64>,
    /// Configured `max_unscheduled_pods` ceiling (`None` when the circuit
    /// breaker is disabled or on non-API processes). Background `LIST`
    /// reconfirmation and silent-watch confirmation expiry run only while
    /// `live.len()` is at or above this threshold.
    reconfirm_threshold: Option<NonZeroU64>,
    /// Timestamp of the latest watch activity (`InitDone`, `Apply`, `Delete`)
    /// or completed background `reconfirm` while `live` is non-empty; `None`
    /// when `live` is empty.
    last_confirmed_at: Option<Instant>,
    /// Timestamp of the earliest unresolved watch error, re-list start, or
    /// failed reconfirmation; cleared on the next live event, reconfirmation,
    /// or completed re-list swap.
    watch_failing_since: Option<Instant>,
}

#[derive(Default)]
struct UnscheduledPodIndex {
    /// Names of qualifying unscheduled pods in the sandbox namespace.
    by_pod: HashSet<Box<str>>,
}

fn parse_resource_version(rv: Option<&str>) -> Option<NonZeroU64> {
    rv.and_then(|raw| raw.parse::<NonZeroU64>().ok())
}

fn is_unscheduled_backlog_pod(pod: &SandboxPodView) -> bool {
    !pod.is_terminal()
        && !pod.is_deleting()
        && pod.node_name().is_none_or(str::is_empty)
        && !pod.has_scheduling_gates()
        && pod.unschedulable_message().is_none()
}

impl UnscheduledPodIndex {
    fn upsert(&mut self, pod: &SandboxPodView) {
        if is_unscheduled_backlog_pod(pod) {
            if !self.by_pod.contains(pod.name()) {
                self.by_pod.insert(pod.name().into());
            }
        } else {
            self.by_pod.remove(pod.name());
        }
    }

    fn remove(&mut self, pod_name: &str) {
        self.by_pod.remove(pod_name);
    }

    fn len(&self) -> u64 {
        u64::try_from(self.by_pod.len()).unwrap_or(u64::MAX)
    }
}

impl UnscheduledPodsState {
    fn needs_reconfirmation(&self) -> bool {
        self.reconfirm_threshold
            .is_some_and(|threshold| self.live.len() >= threshold.get())
    }

    fn should_anchor_reconfirm_failure(&self, list_started_at: Instant) -> bool {
        self.rebuilding.is_none()
            && self.needs_reconfirmation()
            && self
                .last_confirmed_at
                .is_none_or(|confirmed| confirmed < list_started_at)
    }

    /// Earliest timestamp from which an already-unconfirmed above-ceiling
    /// backlog has been unverified, or `now` when the observation was still
    /// fresh.
    fn failure_anchor(&self, now: Instant) -> Instant {
        self.last_confirmed_at
            .filter(|&confirmed| {
                self.needs_reconfirmation()
                    && now.saturating_duration_since(confirmed) >= UNSCHEDULED_POD_CONFIRMATION_TTL
            })
            .unwrap_or(now)
    }
}

impl UnscheduledPods {
    /// Configure the unscheduled-pod ceiling at or above which silent-watch
    /// background reconfirmation and confirmation-TTL expiry apply (`None`
    /// disables both when the circuit breaker is off).
    pub(super) fn set_reconfirm_threshold(&self, threshold: Option<NonZeroU64>) {
        let should_notify = {
            let mut state = self.state.write().unwrap_or_else(PoisonError::into_inner);
            let changed = state.reconfirm_threshold != threshold;
            state.reconfirm_threshold = threshold;
            changed && state.rebuilding.is_none() && state.needs_reconfirmation()
        };
        if should_notify {
            self.reconfirm_notify.notify_one();
        }
    }

    pub(super) async fn reconfirm_notified(&self) {
        self.reconfirm_notify.notified().await;
    }

    pub(super) fn apply(&self, event: &watcher::Event<SandboxPodView>) {
        self.apply_at(event, Instant::now());
    }

    pub(super) fn apply_at(&self, event: &watcher::Event<SandboxPodView>, now: Instant) {
        let mut state = self.state.write().unwrap_or_else(PoisonError::into_inner);
        let delivering = match event {
            watcher::Event::Apply(pod) | watcher::Event::Delete(pod) => {
                let event_rv = parse_resource_version(pod.resource_version());
                if let (Some(ev), Some(reconfirmed)) = (event_rv, state.reconfirmed_rv)
                    && ev <= reconfirmed
                {
                    return;
                }
                match event {
                    watcher::Event::Apply(_) => state.live.upsert(pod),
                    watcher::Event::Delete(_) => state.live.remove(pod.name()),
                    _ => unreachable!(),
                }
                state.max_seen_rv = state.max_seen_rv.max(event_rv);
                state.last_confirmed_at = (state.live.len() > 0).then_some(now);
                true
            }
            watcher::Event::Init => {
                let anchor = state.failure_anchor(now);
                state.rebuilding = Some(UnscheduledPodIndex::default());
                state.rebuilding_max_rv = None;
                state.watch_failing_since.get_or_insert(anchor);
                false
            }
            watcher::Event::InitApply(pod) => {
                state.rebuilding.get_or_insert_default().upsert(pod);
                state.rebuilding_max_rv = state
                    .rebuilding_max_rv
                    .max(parse_resource_version(pod.resource_version()));
                false
            }
            watcher::Event::InitDone => {
                state.live = state.rebuilding.take().unwrap_or_default();
                state.max_seen_rv = state.rebuilding_max_rv.take();
                state.reconfirmed_rv = None;
                state.last_confirmed_at = (state.live.len() > 0).then_some(now);
                true
            }
        };
        if delivering {
            state.watch_failing_since = None;
        }
    }

    /// Record that the sandbox-pod watch errored or ended. Preserves an
    /// existing timestamp so repeated retry failures advance `stale_for`
    /// monotonically until a live event, reconfirmation, or `InitDone` arrives.
    pub(super) fn mark_watch_error(&self) {
        self.mark_watch_error_at(Instant::now());
    }

    pub(super) fn mark_watch_error_at(&self, now: Instant) {
        let mut state = self.state.write().unwrap_or_else(PoisonError::into_inner);
        let anchor = state.failure_anchor(now);
        state.watch_failing_since.get_or_insert(anchor);
    }

    /// Next instant at which `pod_reflector` should reconfirm an at-or-above
    /// ceiling unscheduled backlog across watch silence, or `None` when the
    /// circuit breaker is disabled, the backlog is below the ceiling, or a full
    /// watch re-list is already rebuilding the index.
    pub(super) fn reconfirm_deadline(&self, interval: Duration) -> Option<Instant> {
        let state = self.state.read().unwrap_or_else(PoisonError::into_inner);
        if state.rebuilding.is_some() || !state.needs_reconfirmation() {
            return None;
        }
        Some(
            state
                .last_confirmed_at
                .map_or_else(Instant::now, |confirmed| confirmed + interval),
        )
    }

    /// Replace the live unscheduled set from a bounded `spec.nodeName=` `LIST`
    /// reconciled by `resourceVersion` with watch events observed while that
    /// `LIST` was in flight: only events strictly newer than the `PodList`
    /// snapshot (`event_rv > list_rv`) replay onto the snapshot, so an unbound
    /// `Apply` superseded by a bind before the `LIST` (or a stale `Delete`
    /// before recreate) cannot corrupt the refreshed count. Returns `false`
    /// without mutating `live` if a full watch re-list is active or overlapping
    /// events lack comparable numeric `resourceVersion`s.
    pub(super) fn reconfirm(
        &self,
        list_resource_version: Option<&str>,
        pods: impl IntoIterator<Item = SandboxPodView>,
        events_during_list: &[watcher::Event<SandboxPodView>],
        list_started_at: Instant,
    ) -> bool {
        self.reconfirm_at(
            list_resource_version,
            pods,
            events_during_list,
            list_started_at,
            Instant::now(),
        )
    }

    pub(super) fn reconfirm_at(
        &self,
        list_resource_version: Option<&str>,
        pods: impl IntoIterator<Item = SandboxPodView>,
        events_during_list: &[watcher::Event<SandboxPodView>],
        list_started_at: Instant,
        now: Instant,
    ) -> bool {
        let list_rv = parse_resource_version(list_resource_version);
        let mut refreshed = UnscheduledPodIndex::default();
        let mut effective_rv = list_rv;
        let mut watermark_rv = list_rv;
        for pod in pods {
            effective_rv = effective_rv.max(parse_resource_version(pod.resource_version()));
            refreshed.upsert(&pod);
        }
        let mut state = self.state.write().unwrap_or_else(PoisonError::into_inner);
        if state.rebuilding.is_some() {
            return false;
        }
        if !events_during_list.is_empty() {
            let Some(snapshot_rv) = list_rv else {
                return false;
            };
            for event in events_during_list {
                let pod = match event {
                    watcher::Event::Apply(pod) | watcher::Event::Delete(pod) => pod,
                    watcher::Event::Init
                    | watcher::Event::InitApply(_)
                    | watcher::Event::InitDone => return false,
                };
                let Some(event_rv) = parse_resource_version(pod.resource_version()) else {
                    return false;
                };
                effective_rv = effective_rv.max(Some(event_rv));
                watermark_rv = watermark_rv.max(Some(event_rv));
                if event_rv > snapshot_rv {
                    match event {
                        watcher::Event::Apply(_) => refreshed.upsert(pod),
                        watcher::Event::Delete(_) => refreshed.remove(pod.name()),
                        _ => unreachable!(),
                    }
                }
            }
        }
        if effective_rv
            .zip(state.max_seen_rv)
            .is_some_and(|(eff, seen)| eff < seen)
        {
            if events_during_list.is_empty()
                && state.should_anchor_reconfirm_failure(list_started_at)
            {
                let anchor = state.last_confirmed_at.unwrap_or(now);
                state.watch_failing_since.get_or_insert(anchor);
            }
            return false;
        }
        state.live = refreshed;
        state.max_seen_rv = state.max_seen_rv.max(effective_rv);
        state.reconfirmed_rv = state.reconfirmed_rv.max(watermark_rv);
        state.last_confirmed_at = (state.live.len() > 0).then_some(now);
        state.watch_failing_since = None;
        true
    }

    /// Record that a bounded background reconfirmation `LIST` failed or timed
    /// out without fresh watch confirmation since `list_started_at`, anchoring
    /// staleness at `last_confirmed_at` so `stale_for` reflects the full
    /// unconfirmed span. Returns `true` when the failure remains unconfirmed.
    pub(super) fn mark_reconfirm_failed(&self, list_started_at: Instant) -> bool {
        self.mark_reconfirm_failed_at(list_started_at, Instant::now())
    }

    pub(super) fn mark_reconfirm_failed_at(&self, list_started_at: Instant, now: Instant) -> bool {
        let mut state = self.state.write().unwrap_or_else(PoisonError::into_inner);
        if !state.should_anchor_reconfirm_failure(list_started_at) {
            return false;
        }
        let anchor = state.last_confirmed_at.unwrap_or(now);
        state.watch_failing_since.get_or_insert(anchor);
        true
    }

    /// Read the unscheduled-pod backlog. `ready` is the pod reflector's
    /// initial-list readiness.
    pub(super) fn count(&self, ready: bool) -> UnscheduledPodBacklog {
        self.count_at(ready, Instant::now())
    }

    pub(super) fn count_at(&self, ready: bool, now: Instant) -> UnscheduledPodBacklog {
        if !ready {
            return UnscheduledPodBacklog::Unknown(UnscheduledPodBacklogUnknown::PodCacheCold);
        }
        let state = self.state.read().unwrap_or_else(PoisonError::into_inner);
        let count = state.live.len();
        let silent_stall_since = state
            .needs_reconfirmation()
            .then_some(state.last_confirmed_at)
            .flatten()
            .filter(|&confirmed| {
                now.saturating_duration_since(confirmed) >= UNSCHEDULED_POD_CONFIRMATION_TTL
            });
        let stale_since = match (state.watch_failing_since, silent_stall_since) {
            (Some(failing), Some(silent)) => Some(failing.min(silent)),
            (Some(failing), None) => Some(failing),
            (None, Some(silent)) => Some(silent),
            (None, None) => None,
        };
        if let Some(since) = stale_since {
            return UnscheduledPodBacklog::Stale {
                last_count: count,
                stale_for: now.saturating_duration_since(since),
            };
        }
        UnscheduledPodBacklog::Fresh(count)
    }
}

#[cfg(test)]
#[path = "unscheduled_pods/tests.rs"]
mod tests;
