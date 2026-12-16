//! Periodic memory gauges for the sandbox cgroup parent.

use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use pplx_space_cgroup_v2::io::{CgroupIoBytes, read_cgroup_io_bytes};
use pplx_space_cgroup_v2::memory::{
    CgroupMemoryEvents, CgroupMemoryState, read_cgroup_memory_state,
};
use pplx_space_cgroup_v2::occupancy::read_nr_dying_descendants;
use tokio::time::MissedTickBehavior;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::metrics::node_memory::{self, CumulativeFamily};

const EMIT_INTERVAL: Duration = Duration::from_secs(15);

/// Emits the gauges of the cgroup at `cgroup_dir` every [`EMIT_INTERVAL`].
pub fn start_node_memory_metrics(
    cgroup_dir: PathBuf,
    shutdown_token: CancellationToken,
    task_tracker: &TaskTracker,
) {
    task_tracker.spawn(async move {
        let sampler = Arc::new(Mutex::new(Sampler::new(cgroup_dir)));
        let mut interval = tokio::time::interval(EMIT_INTERVAL);
        interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                biased;
                _ = shutdown_token.cancelled() => return,
                _ = interval.tick() => {}
            }
            let sampler = sampler.clone();
            let tick = move || {
                sampler
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .tick();
            };
            if let Err(error) = tokio::task::spawn_blocking(tick).await {
                tracing::warn!(%error, "node memory metrics tick panicked");
            }
        }
    });
}

/// Reads the parent cgroup once per tick. It keeps the previous reading of
/// every cumulative counter to count growth, and logs a read failure once
/// and its recovery once; `read_success` carries the ongoing state.
struct Sampler {
    cgroup_dir: PathBuf,
    previous_counters: Option<Vec<Cumulative>>,
    /// The previous `io.stat` reading, `None` after a failed read so the
    /// next readable one is a baseline.
    previous_io: Option<CgroupIoBytes>,
    failing: bool,
}

/// One cumulative kernel counter of the parent: its metric family, its tag
/// value within the family, and its current value.
pub(super) type Cumulative = (CumulativeFamily, &'static str, u64);

impl Sampler {
    fn new(cgroup_dir: PathBuf) -> Self {
        Self {
            cgroup_dir,
            previous_counters: None,
            previous_io: None,
            failing: false,
        }
    }

    fn tick(&mut self) {
        let state = match read_cgroup_memory_state(&self.cgroup_dir) {
            Ok(state) => state,
            Err(error) => {
                node_memory::space_cgroup_read_success(false);
                if !std::mem::replace(&mut self.failing, true) {
                    tracing::warn!(
                        cgroup = %self.cgroup_dir.display(),
                        %error,
                        "cannot read sandbox cgroup parent memory state"
                    );
                }
                return;
            }
        };
        if std::mem::replace(&mut self.failing, false) {
            tracing::info!(
                cgroup = %self.cgroup_dir.display(),
                "sandbox cgroup parent memory state readable again"
            );
        }
        node_memory::space_cgroup(&state);
        node_memory::space_cgroup_headroom(&state);
        // `io.stat` exists only with the io controller enabled, and
        // `cgroup.stat` predates every supported kernel; neither failure
        // hides the memory reading.
        let io = read_cgroup_io_bytes(&self.cgroup_dir).ok();
        if let Ok(Some(dying)) = read_nr_dying_descendants(&self.cgroup_dir) {
            node_memory::space_cgroup_dying_descendants(dying);
        }
        if let Some(io) = &io {
            let growth = io.growth_since(self.previous_io.as_ref());
            node_memory::space_cgroup_io_growth(growth);
        }
        self.previous_io = io;
        let counters = cumulative_counters(&state);
        for &(family, key, total) in &counters {
            node_memory::space_cgroup_cumulative(family, key, total);
        }
        if let Some(previous) = self.previous_counters.replace(counters.clone()) {
            for (family, key, count) in growth(&previous, &counters) {
                node_memory::space_cgroup_growth(family, key, count);
            }
        }
        node_memory::space_cgroup_read_success(true);
    }
}

/// Every cumulative counter of one reading. Every `memory.events` count
/// appears, as does every `memory.events.local` count when that file is
/// readable; an event key missing from an existing file reads 0. A
/// `memory.stat` counter appears only when the kernel reports it, so a
/// missing key emits nothing rather than 0.
pub(super) fn cumulative_counters(state: &CgroupMemoryState) -> Vec<Cumulative> {
    let mut counters: Vec<Cumulative> = event_counts(&state.events)
        .into_iter()
        .map(|(event, total)| (CumulativeFamily::Events, event, total))
        .collect();
    if let Some(local) = &state.events_local {
        counters.extend(
            event_counts(local)
                .into_iter()
                .map(|(event, total)| (CumulativeFamily::LocalEvents, event, total)),
        );
    }
    counters.extend(
        state
            .reclaim
            .named()
            .into_iter()
            .filter_map(|(stat, total)| Some((CumulativeFamily::Stat, stat, total?))),
    );
    counters
}

/// Each counter's growth since `previous`, skipping counters that did not
/// grow or that `previous` lacks. A counter that went backwards belongs to a
/// recreated cgroup; its new value is the next baseline, not a count.
pub(super) fn growth(previous: &[Cumulative], current: &[Cumulative]) -> Vec<Cumulative> {
    current
        .iter()
        .filter_map(|&(family, key, after)| {
            let &(_, _, before) = previous
                .iter()
                .find(|&&(f, k, _)| f == family && k == key)?;
            (after > before).then(|| (family, key, after - before))
        })
        .collect()
}

/// Each `memory.events` count, keyed by its `event` tag value.
fn event_counts(events: &CgroupMemoryEvents) -> [(&'static str, u64); 6] {
    [
        ("low", events.low),
        ("high", events.high),
        ("max", events.max),
        ("oom", events.oom),
        ("oom_kill", events.oom_kill),
        ("oom_group_kill", events.oom_group_kill),
    ]
}

#[cfg(test)]
mod tests;
