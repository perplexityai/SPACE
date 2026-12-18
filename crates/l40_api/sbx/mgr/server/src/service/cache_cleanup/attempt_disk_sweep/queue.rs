//! Bounded, insertion-ordered trigger queue and per-sandbox exponential backoff
//! for the leftover attempt-disk sweep.

use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet, VecDeque};
use std::time::{Duration, Instant};

use pplx_space_sandbox_model::SandboxId;

use crate::metrics::sandbox::worker::{
    attempt_disk_sweep_queue_overflow, attempt_disk_sweep_stuck,
};

pub(super) const QUEUE_CAPACITY: usize = 256;
pub(super) const DRAIN_CAP_PER_TICK: usize = 8;
pub(super) const INITIAL_BACKOFF: Duration = Duration::from_secs(60);
pub(super) const MAX_BACKOFF: Duration = Duration::from_secs(30 * 60);
pub(super) const STUCK_FAILURE_THRESHOLD: u32 = 10;

/// Injectable monotonic clock so backoff and stuck-alert behavior can be
/// tested deterministically without real sleeps.
#[allow(dead_code)]
pub(super) trait AttemptDiskSweepClock: Send + Sync {
    fn now(&self) -> Instant;
}

#[allow(dead_code)]
#[derive(Debug, Default)]
pub(super) struct MonotonicClock;

impl AttemptDiskSweepClock for MonotonicClock {
    fn now(&self) -> Instant {
        Instant::now()
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct QueueEntry {
    consecutive_failures: u32,
    next_eligible_at: Option<Instant>,
}

/// Computes the per-sandbox exponential backoff: 60s doubling up to 30 minutes,
/// with no give-up.
pub(super) fn backoff_for_failures(consecutive_failures: u32) -> Duration {
    let shift = consecutive_failures.saturating_sub(1).min(5);
    let secs = INITIAL_BACKOFF.as_secs().saturating_mul(1u64 << shift);
    Duration::from_secs(secs.min(MAX_BACKOFF.as_secs()))
}

/// Fixed-capacity insertion-ordered set of sandboxes awaiting leftover
/// attempt-disk settlement, with per-sandbox exponential backoff and fair
/// rotation of backed-off entries.
#[allow(dead_code)]
#[derive(Debug)]
pub(super) struct AttemptDiskSweepQueue {
    capacity: usize,
    drain_cap: usize,
    order: VecDeque<SandboxId>,
    queued: HashSet<SandboxId>,
    entries: HashMap<SandboxId, QueueEntry>,
}

impl Default for AttemptDiskSweepQueue {
    fn default() -> Self {
        Self::new()
    }
}

#[allow(dead_code)]
impl AttemptDiskSweepQueue {
    pub(super) fn new() -> Self {
        Self::with_limits(QUEUE_CAPACITY, DRAIN_CAP_PER_TICK)
    }

    pub(super) fn with_limits(capacity: usize, drain_cap: usize) -> Self {
        Self {
            capacity,
            drain_cap,
            order: VecDeque::new(),
            queued: HashSet::new(),
            entries: HashMap::new(),
        }
    }

    pub(super) fn len(&self) -> usize {
        self.entries.len()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Enqueue `sandbox_id` for sweep attention.
    ///
    /// Deduplicates existing entries without resetting their backoff state.
    /// On capacity overflow, drops the insert, emits the overflow metric, and
    /// returns `false` so the periodic scan rediscovers the sandbox later.
    pub(super) fn enqueue(&mut self, sandbox_id: SandboxId) -> bool {
        if self.entries.contains_key(&sandbox_id) {
            return true;
        }
        if self.entries.len() >= self.capacity {
            attempt_disk_sweep_queue_overflow();
            return false;
        }
        self.entries.insert(sandbox_id, QueueEntry::default());
        self.queued.insert(sandbox_id);
        self.order.push_back(sandbox_id);
        true
    }

    /// Whether `sandbox_id` is currently eligible for a sweep attempt at `now`.
    pub(super) fn is_eligible(&self, sandbox_id: SandboxId, now: Instant) -> bool {
        self.entries
            .get(&sandbox_id)
            .and_then(|entry| entry.next_eligible_at)
            .is_none_or(|due| now >= due)
    }

    /// Drain up to `drain_cap` (8 by default) eligible entries in insertion
    /// order. Ineligible (backed-off) entries rotate to the back so they never
    /// starve eligible entries behind them.
    pub(super) fn drain_eligible(&mut self, now: Instant) -> Vec<SandboxId> {
        let mut drained = Vec::with_capacity(self.drain_cap.min(self.order.len()));
        let mut remaining = self.order.len();
        while remaining > 0 && drained.len() < self.drain_cap {
            remaining -= 1;
            let Some(sandbox_id) = self.order.pop_front() else {
                break;
            };
            let Some(entry) = self.entries.get(&sandbox_id) else {
                self.queued.remove(&sandbox_id);
                continue;
            };
            let eligible = entry.next_eligible_at.is_none_or(|due| now >= due);
            if eligible {
                self.queued.remove(&sandbox_id);
                drained.push(sandbox_id);
            } else {
                self.order.push_back(sandbox_id);
            }
        }
        drained
    }

    /// Record a retryable failure, deferral, or alert-only outcome where a
    /// leftover remains. Doubles backoff from 60s up to 30m, emits the stuck
    /// alert metric once `consecutive_failures` reaches 10, and keeps the
    /// sandbox queued at the back for future ticks.
    pub(super) fn record_failure(&mut self, sandbox_id: SandboxId, now: Instant) -> u32 {
        let len = self.entries.len();
        let entry = match self.entries.entry(sandbox_id) {
            Entry::Occupied(occupied) => occupied.into_mut(),
            Entry::Vacant(vacant) => {
                if len >= self.capacity {
                    attempt_disk_sweep_queue_overflow();
                    return 0;
                }
                vacant.insert(QueueEntry::default())
            }
        };
        entry.consecutive_failures = entry.consecutive_failures.saturating_add(1);
        let failures = entry.consecutive_failures;
        entry.next_eligible_at = Some(now + backoff_for_failures(failures));
        if failures >= STUCK_FAILURE_THRESHOLD {
            attempt_disk_sweep_stuck();
        }
        if self.queued.insert(sandbox_id) {
            self.order.push_back(sandbox_id);
        }
        failures
    }

    /// Reset backoff and remove `sandbox_id` once every leftover is settled or
    /// no leftover remains.
    pub(super) fn record_settled_or_clean(&mut self, sandbox_id: SandboxId) {
        self.entries.remove(&sandbox_id);
        if self.queued.remove(&sandbox_id) {
            self.order.retain(|id| *id != sandbox_id);
        }
    }

    #[cfg(test)]
    pub(super) fn failure_count(&self, sandbox_id: SandboxId) -> u32 {
        self.entries
            .get(&sandbox_id)
            .map_or(0, |entry| entry.consecutive_failures)
    }

    #[cfg(test)]
    pub(super) fn next_eligible_at(&self, sandbox_id: SandboxId) -> Option<Instant> {
        self.entries
            .get(&sandbox_id)
            .and_then(|entry| entry.next_eligible_at)
    }
}
