//! Per-client index of live sandbox pods, maintained from the sandbox-pod
//! reflector's watch events, so the live cap counts a client's sandboxes
//! without scanning the whole cache on every check.
//!
//! The index maps a `space.pplx.net/client-id` label value to the sandboxes
//! that have at least one qualifying pod carrying it: a sandbox or restore pod
//! that's neither terminal nor being deleted, the same rule the network-slot
//! index uses. A pending pod counts. A deleting one doesn't: its sandbox was
//! deleted or its pod is being replaced, and one stuck terminating on a lost
//! node must not hold its client's slot until the node is removed. Nor does a
//! drain's stopped re-placement pod (checkpoint
//! [`STOPPED_MATERIALIZATION_CHECKPOINT`]): it runs no VM and stays up only
//! until the drain releases it, so its sandbox is `stopped` like one whose pod
//! ended with its VM. A sandbox leaves a value's set only when its last
//! qualifying pod does. Keyed by pod name, so repeated and reordered watch
//! events land idempotently, and rebuilt whole on a re-list
//! (`Init`, `InitApply`, `InitDone`), like [`super::sandbox_pod_view`]'s
//! network-slot index.
//!
//! The index also records whether it can be trusted. A watch that breaks
//! after its initial list keeps serving its old index while readiness stays
//! green, so a count answers [`LiveSandboxCountUnknown::PodCacheStale`]:
//!
//! - from a watch error, or the end of the watch stream, until the next live
//!   event or completed re-list;
//! - during a re-list, until its rebuilt index is swapped in.
//!
//! A healthy watch that's merely quiet stays trusted however long it's quiet.
//! The watcher reconnects on its own when a watch delivers nothing for its
//! idle timeout, so a dead connection surfaces as a reconnect, which replays
//! missed events from the last resource version, or as an error or re-list.
//!
//! A stale count is never used to refuse: the cap then checks the pending set
//! alone (see `pplx_space_sandbox_admission::client_live_cap`), so a frozen
//! index can't keep a client refused for sandboxes it has already deleted.

use std::{
    collections::HashMap,
    sync::{Arc, PoisonError, RwLock},
};

use kube::runtime::watcher;
use pplx_space_accounts::ClientId;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_pod::STOPPED_MATERIALIZATION_CHECKPOINT;
use tokio::time::Instant;

use super::sandbox_pod_view::{SandboxPodKey, SandboxPodView};
use pplx_space_substrate::{
    CountedIds, LiveCountExclusions, LiveSandboxCount, LiveSandboxCountUnknown, LiveSandboxUsage,
};

#[derive(Clone, Default)]
pub(super) struct ClientLivePods {
    index: Arc<RwLock<ClientLivePodsState>>,
}

/// The index and its freshness sit under one lock, so a count never reads
/// a fresh flag and then an index a re-list has since started replacing.
#[derive(Default)]
struct ClientLivePodsState {
    live: ClientLivePodIndex,
    rebuilding: Option<(ClientLivePodIndex, Instant)>,
    /// Onset of the current watch error or stream end; cleared by the next live
    /// event or the re-list's swap, and preserved across repeated errors until
    /// recovery so callers can measure continuous outage duration.
    watch_failing_since: Option<Instant>,
    /// Monotonic generation bumped on every watch fault, re-list start,
    /// re-list swap, and recovery from a faulted watch, so readers bracketing
    /// `pod_store` detect a fault or re-list that started and finished between
    /// their two samples.
    watch_generation: u64,
}

type PodMemoryEntry = (Box<str>, Option<u64>);
type ClientSandboxes = HashMap<SandboxId, Vec<PodMemoryEntry>>;

#[derive(Default)]
struct ClientLivePodIndex {
    /// Pod name -> the label value, sandbox, and declared memory (MiB) it
    /// counts for. Holds only qualifying pods. Keyed by name alone because the
    /// sandbox-pod watch is scoped to one namespace.
    by_pod: HashMap<Box<str>, (ClientId, SandboxId, Option<u64>)>,
    /// Label value -> sandbox -> its qualifying pods and declared memory (MiB).
    by_client: HashMap<ClientId, ClientSandboxes>,
}

/// The label value, sandbox, and declared memory a pod counts for, when it
/// qualifies.
fn qualifying(pod: &SandboxPodView) -> Option<(ClientId, SandboxId, Option<u64>)> {
    if pod.is_terminal()
        || pod.is_deleting()
        || pod.annotation(SandboxPodKey::Checkpoint) == Some(STOPPED_MATERIALIZATION_CHECKPOINT)
    {
        return None;
    }
    let client = pod.client_id()?;
    let sandbox = pod
        .annotation_or_label(SandboxPodKey::SandboxId)
        .and_then(|value| value.parse::<SandboxId>().ok())?;
    Some((client, sandbox, pod.memory_mib()))
}

impl ClientLivePodIndex {
    fn upsert(&mut self, pod: &SandboxPodView) {
        let next = qualifying(pod);
        if self.by_pod.get(pod.name()) == next.as_ref() {
            return;
        }
        self.remove(pod.name());
        let Some((client, sandbox, memory_mib)) = next else {
            return;
        };
        let pod_name: Box<str> = pod.name().into();
        self.by_client
            .entry(client.clone())
            .or_default()
            .entry(sandbox)
            .or_default()
            .push((pod_name.clone(), memory_mib));
        self.by_pod.insert(pod_name, (client, sandbox, memory_mib));
    }

    fn remove(&mut self, pod_name: &str) {
        let Some((client, sandbox, _)) = self.by_pod.remove(pod_name) else {
            return;
        };
        let Some(sandboxes) = self.by_client.get_mut(&client) else {
            return;
        };
        if let Some(pods) = sandboxes.get_mut(&sandbox) {
            if let Some(pos) = pods.iter().position(|(name, _)| name.as_ref() == pod_name) {
                pods.swap_remove(pos);
            }
            if pods.is_empty() {
                sandboxes.remove(&sandbox);
            }
        }
        if sandboxes.is_empty() {
            self.by_client.remove(&client);
        }
    }

    fn count_usage(
        &self,
        ids: &CountedIds,
        exclusions: &LiveCountExclusions<'_>,
        fallback_memory_mib: u64,
    ) -> (u64, u64) {
        let mut counted: HashMap<SandboxId, Option<u64>> = HashMap::new();
        let mut add = |sandboxes: &ClientSandboxes| {
            for (sandbox, pods) in sandboxes {
                if exclusions.excludes(*sandbox) {
                    continue;
                }
                let memory_mib = pods.iter().filter_map(|(_, mem)| *mem).max();
                counted
                    .entry(*sandbox)
                    .and_modify(|existing| *existing = (*existing).max(memory_mib))
                    .or_insert(memory_mib);
            }
        };
        match ids {
            CountedIds::Exactly(ids) => {
                for id in ids {
                    if let Some(sandboxes) = self.by_client.get(id) {
                        add(sandboxes);
                    }
                }
            }
            CountedIds::AllExcept(_) => {
                for (id, sandboxes) in &self.by_client {
                    if ids.counts(id) {
                        add(sandboxes);
                    }
                }
            }
        }
        let count = u64::try_from(counted.len()).unwrap_or(u64::MAX);
        let memory_mib = counted.values().fold(0u64, |acc, mem| {
            acc.saturating_add(mem.unwrap_or(fallback_memory_mib))
        });
        (count, memory_mib)
    }
}

impl ClientLivePods {
    /// Apply one watch event. A re-list (`Init` through `InitDone`) keeps the
    /// count untrusted until the rebuilt index is swapped in: the old index
    /// it replaces may be missing pods created during the watch gap. A live
    /// `Apply` or `Delete`, or the swap, shows the watch is delivering again.
    pub(super) fn apply(&self, event: &watcher::Event<SandboxPodView>) {
        let mut state = self.index.write().unwrap_or_else(PoisonError::into_inner);
        let delivering = match event {
            watcher::Event::Apply(pod) => {
                state.live.upsert(pod);
                true
            }
            watcher::Event::Delete(pod) => {
                state.live.remove(pod.name());
                true
            }
            watcher::Event::Init => {
                let since = state.rebuilding.as_ref().map_or_else(Instant::now, |p| p.1);
                state.rebuilding = Some((ClientLivePodIndex::default(), since));
                state.watch_generation = state.watch_generation.wrapping_add(1);
                false
            }
            watcher::Event::InitApply(pod) => {
                state
                    .rebuilding
                    .get_or_insert_with(|| (ClientLivePodIndex::default(), Instant::now()))
                    .0
                    .upsert(pod);
                false
            }
            watcher::Event::InitDone => {
                state.live = state
                    .rebuilding
                    .take()
                    .map(|(index, _)| index)
                    .unwrap_or_default();
                state.watch_generation = state.watch_generation.wrapping_add(1);
                true
            }
        };
        if delivering
            && state.watch_failing_since.take().is_some()
            && !matches!(event, watcher::Event::InitDone)
        {
            state.watch_generation = state.watch_generation.wrapping_add(1);
        }
    }

    /// The watch returned an error, or its stream ended: stop trusting the
    /// index until the next live event or completed re-list.
    pub(super) fn mark_watch_error(&self) {
        let mut state = self.index.write().unwrap_or_else(PoisonError::into_inner);
        state.watch_failing_since.get_or_insert_with(Instant::now);
        state.watch_generation = state.watch_generation.wrapping_add(1);
    }

    /// The current watch generation when `ready` (initial list completed) and
    /// the watch is neither faulted nor mid-re-list, or `None` otherwise.
    pub(super) fn healthy_watch_generation(&self, ready: bool) -> Option<u64> {
        if !ready {
            return None;
        }
        let state = self.index.read().unwrap_or_else(PoisonError::into_inner);
        (state.watch_failing_since.is_none() && state.rebuilding.is_none())
            .then_some(state.watch_generation)
    }

    /// Earliest continuous timestamp since which the watch has been faulted or
    /// mid-re-list (`Init` through `InitDone`), or `None` when delivering.
    pub(super) fn unhealthy_since(&self) -> Option<Instant> {
        let state = self.index.read().unwrap_or_else(PoisonError::into_inner);
        match (
            state.watch_failing_since,
            state.rebuilding.as_ref().map(|(_, since)| *since),
        ) {
            (Some(err_at), Some(relist_at)) => Some(err_at.min(relist_at)),
            (Some(at), None) | (None, Some(at)) => Some(at),
            (None, None) => None,
        }
    }

    /// True from a watch error or stream end until the next live event or
    /// completed re-list. A healthy re-list (`Init` through `InitDone` without
    /// a preceding error) leaves this `false` while [`Self::count`] reports
    /// [`LiveSandboxCountUnknown::PodCacheStale`] until the swap completes.
    #[cfg(test)]
    pub(super) fn is_watch_failing(&self) -> bool {
        self.watch_failing_since().is_some()
    }

    /// Timestamp when the current unbroken watch-error streak started, or
    /// `None` when the watch has delivered since its last error.
    #[cfg(test)]
    pub(super) fn watch_failing_since(&self) -> Option<Instant> {
        self.index
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .watch_failing_since
    }

    /// Count the distinct sandboxes, other than `activating` and those in
    /// `already_pending`, with a qualifying pod labeled with an id `ids`
    /// selects. `ready` is the reflector's initial-list readiness.
    pub(super) fn count(
        &self,
        ids: &CountedIds,
        exclusions: &LiveCountExclusions<'_>,
        ready: bool,
    ) -> LiveSandboxCount {
        match self.count_usage(ids, exclusions, 0, ready) {
            LiveSandboxUsage::Known { count, .. } => LiveSandboxCount::Known(count),
            LiveSandboxUsage::Unknown(reason) => LiveSandboxCount::Unknown(reason),
        }
    }

    /// Count the distinct sandboxes and sum their declared memory (in MiB),
    /// using `fallback_memory_mib` for any sandbox whose qualifying pods omit
    /// `space.pplx.net/memory-mib`.
    pub(super) fn count_usage(
        &self,
        ids: &CountedIds,
        exclusions: &LiveCountExclusions<'_>,
        fallback_memory_mib: u64,
        ready: bool,
    ) -> LiveSandboxUsage {
        if !ready {
            return LiveSandboxUsage::Unknown(LiveSandboxCountUnknown::PodCacheCold);
        }
        let state = self.index.read().unwrap_or_else(PoisonError::into_inner);
        if state.watch_failing_since.is_some() || state.rebuilding.is_some() {
            return LiveSandboxUsage::Unknown(LiveSandboxCountUnknown::PodCacheStale);
        }
        let (count, memory_mib) = state.live.count_usage(ids, exclusions, fallback_memory_mib);
        LiveSandboxUsage::Known { count, memory_mib }
    }
}

#[cfg(test)]
#[path = "client_live_pods/tests.rs"]
mod tests;
