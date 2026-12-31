//! Bounded, insertion-ordered trigger queue and per-sandbox exponential backoff
//! for the leftover attempt-disk sweep.
//!
//! ## Saturation and untracked sandboxes
//!
//! The queue tracks at most 256 sandboxes in memory. When the queue is
//! saturated, an untracked sandbox discovered by the periodic inventory scan is
//! not inserted (`enqueue` returns [`EnqueueOutcome::Overflow`] and
//! `record_failure` returns [`FailureOutcome::UntrackedOverflow`]). Untracked
//! sandboxes do not receive queue backoff or stuck-transition tracking;
//! instead, they are retried at most once per periodic-scan visit, so the
//! periodic scan's own cadence bounds their retry rate until a tracked sandbox
//! settles and frees queue capacity.
//!
//! ## Cancellation safety and single-batch lease
//!
//! [`AttemptDiskSweepQueue::drain_eligible`] returns a [`DrainLease`] guard
//! carrying a monotonic [`DrainLeaseId`] generation. Only one non-empty lease
//! may be outstanding at a time: while a lease is live, additional
//! `drain_eligible` calls return an empty lease so overlapping callers cannot
//! process the same sandboxes concurrently. Drained sandboxes remain in `order`
//! (rotated to the back) and in `entries` until the caller records an outcome.
//! Lease-scoped outcomes ([`AttemptDiskSweepQueue::record_lease_failure`] and
//! [`AttemptDiskSweepQueue::record_lease_settled_or_clean`]) are checked
//! against the active lease's generation and bounded drained set (at most
//! [`DRAIN_CAP_PER_TICK`] = 8 ids), so a delayed or duplicate lease outcome
//! cannot corrupt a freshly re-enqueued entry or resurrect a settled sandbox.
//! Periodic-scan failures continue to use
//! [`AttemptDiskSweepQueue::record_failure`].

use std::collections::hash_map::Entry;
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, PoisonError};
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
#[allow(
    dead_code,
    reason = "only tests reach it until the leftover attempt-disk sweep runs"
)]
pub(super) trait AttemptDiskSweepClock: Send + Sync {
    fn now(&self) -> Instant;
}

#[allow(
    dead_code,
    reason = "only tests reach it until the leftover attempt-disk sweep runs"
)]
#[derive(Debug, Default)]
pub(super) struct MonotonicClock;

impl AttemptDiskSweepClock for MonotonicClock {
    fn now(&self) -> Instant {
        Instant::now()
    }
}

/// Outcome of [`AttemptDiskSweepQueue::enqueue`].
#[allow(
    dead_code,
    reason = "only tests reach it until the leftover attempt-disk sweep runs"
)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum EnqueueOutcome {
    Enqueued,
    AlreadyQueued,
    Overflow,
}

/// Outcome of [`AttemptDiskSweepQueue::record_failure`].
#[allow(
    dead_code,
    reason = "only tests reach it until the leftover attempt-disk sweep runs"
)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum FailureOutcome {
    /// Failure recorded for a tracked sandbox. `entered_stuck` is `true` only
    /// on the single transition to [`STUCK_FAILURE_THRESHOLD`] (10) and rearms
    /// after [`AttemptDiskSweepQueue::record_settled_or_clean`].
    Recorded {
        consecutive_failures: u32,
        entered_stuck: bool,
    },
    /// Queue is saturated and the sandbox is not tracked; it was not inserted
    /// and will be revisited only at the periodic scan's cadence.
    UntrackedOverflow,
    /// Ignored because the lease generation is no longer active or the sandbox
    /// was already settled/consumed under that lease; neither resurrects a
    /// removed entry nor applies backoff to a freshly re-enqueued entry.
    StaleLease,
}

/// Monotonic generation token identifying a single [`DrainLease`].
///
/// Generation ids are queue-local and valid only for the
/// [`AttemptDiskSweepQueue`] instance that issued them.
#[allow(
    dead_code,
    reason = "only tests reach it until the leftover attempt-disk sweep runs"
)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct DrainLeaseId(u64);

#[derive(Debug, Default)]
struct ActiveBatch {
    /// Monotonically incremented whenever a non-empty lease is issued.
    next_generation: u64,
    /// Generation of the currently live lease, or `None` when idle.
    active_generation: Option<u64>,
    /// Bounded to `drain_cap` (8): drained ids whose outcome is still owned by
    /// the live lease. Settling or recording a lease outcome removes the id;
    /// settling an undrained id never inserts anything.
    live_ids: Vec<SandboxId>,
}

/// Guard for the single outstanding batch returned by
/// [`AttemptDiskSweepQueue::drain_eligible`].
///
/// While a non-empty lease is live, additional `drain_eligible` calls return an
/// empty lease. Dropping the lease releases the batch slot; any drained id
/// without a recorded outcome remains in the queue (rotated to the back with
/// its backoff state intact).
///
/// # Caller contract
///
/// The caller must bound batch processing time and drop this lease on
/// cancellation. There is intentionally no timeout-based release: a forgotten
/// or leaked lease starves subsequent drains until it is dropped.
#[allow(
    dead_code,
    reason = "only tests reach it until the leftover attempt-disk sweep runs"
)]
#[derive(Debug)]
pub(super) struct DrainLease {
    id: DrainLeaseId,
    ids: Vec<SandboxId>,
    active_batch: Option<Arc<Mutex<ActiveBatch>>>,
}

#[allow(
    dead_code,
    reason = "only tests reach it until the leftover attempt-disk sweep runs"
)]
impl DrainLease {
    fn empty() -> Self {
        Self {
            id: DrainLeaseId(0),
            ids: Vec::new(),
            active_batch: None,
        }
    }

    pub(super) fn id(&self) -> DrainLeaseId {
        self.id
    }

    pub(super) fn ids(&self) -> &[SandboxId] {
        &self.ids
    }

    pub(super) fn len(&self) -> usize {
        self.ids.len()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.ids.is_empty()
    }
}

impl Drop for DrainLease {
    fn drop(&mut self) {
        if let Some(active_batch) = self.active_batch.take() {
            let mut batch = active_batch.lock().unwrap_or_else(PoisonError::into_inner);
            if batch.active_generation == Some(self.id.0) {
                batch.active_generation = None;
                batch.live_ids.clear();
            }
        }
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
///
/// Invariant: `order` and `entries` contain the exact same set of `SandboxId`s
/// with no duplicates in `order`.
#[allow(
    dead_code,
    reason = "only tests reach it until the leftover attempt-disk sweep runs"
)]
#[derive(Debug)]
pub(super) struct AttemptDiskSweepQueue {
    capacity: usize,
    drain_cap: usize,
    order: VecDeque<SandboxId>,
    entries: HashMap<SandboxId, QueueEntry>,
    active_batch: Arc<Mutex<ActiveBatch>>,
}

impl Default for AttemptDiskSweepQueue {
    fn default() -> Self {
        Self::new()
    }
}

#[allow(
    dead_code,
    reason = "only tests reach it until the leftover attempt-disk sweep runs"
)]
impl AttemptDiskSweepQueue {
    pub(super) fn new() -> Self {
        Self::with_limits(QUEUE_CAPACITY, DRAIN_CAP_PER_TICK)
    }

    /// Creates a queue with custom limits.
    ///
    /// # Panics
    ///
    /// Panics if `drain_cap` exceeds [`DRAIN_CAP_PER_TICK`] (8), keeping
    /// active-batch tracking strictly bounded.
    pub(super) fn with_limits(capacity: usize, drain_cap: usize) -> Self {
        assert!(
            drain_cap <= DRAIN_CAP_PER_TICK,
            "drain_cap ({drain_cap}) must not exceed DRAIN_CAP_PER_TICK ({DRAIN_CAP_PER_TICK})"
        );
        Self {
            capacity,
            drain_cap,
            order: VecDeque::new(),
            entries: HashMap::new(),
            active_batch: Arc::new(Mutex::new(ActiveBatch {
                next_generation: 0,
                active_generation: None,
                live_ids: Vec::with_capacity(drain_cap),
            })),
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
    /// returns [`EnqueueOutcome::Overflow`] so the periodic scan rediscovers
    /// the sandbox on its own cadence.
    pub(super) fn enqueue(&mut self, sandbox_id: SandboxId) -> EnqueueOutcome {
        if self.entries.contains_key(&sandbox_id) {
            return EnqueueOutcome::AlreadyQueued;
        }
        if self.entries.len() >= self.capacity {
            attempt_disk_sweep_queue_overflow();
            return EnqueueOutcome::Overflow;
        }
        self.entries.insert(sandbox_id, QueueEntry::default());
        self.order.push_back(sandbox_id);
        EnqueueOutcome::Enqueued
    }

    /// Whether `sandbox_id` is currently eligible for a sweep attempt at `now`.
    ///
    /// Untracked sandboxes return `true` because they have no queue backoff and
    /// are gated by the periodic scan's cadence.
    pub(super) fn is_eligible(&self, sandbox_id: SandboxId, now: Instant) -> bool {
        self.entries
            .get(&sandbox_id)
            .and_then(|entry| entry.next_eligible_at)
            .is_none_or(|due| now >= due)
    }

    /// Drain up to `drain_cap` (8 by default) eligible entries in insertion
    /// order, returning a [`DrainLease`] that prevents overlapping drains.
    ///
    /// While another non-empty lease is live, returns an empty lease without
    /// mutating queue order. Both drained entries and ineligible (backed-off)
    /// entries rotate to the back of `order` and remain tracked until an
    /// outcome is recorded. That prevents backed-off entries from starving
    /// eligible ones behind them and keeps drained batches recoverable if a
    /// tick is cancelled before recording outcomes.
    pub(super) fn drain_eligible(&mut self, now: Instant) -> DrainLease {
        let mut batch = self
            .active_batch
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if batch.active_generation.is_some() {
            return DrainLease::empty();
        }

        let mut drained = Vec::with_capacity(self.drain_cap.min(self.order.len()));
        let mut remaining = self.order.len();
        while remaining > 0 && drained.len() < self.drain_cap {
            remaining -= 1;
            let Some(sandbox_id) = self.order.pop_front() else {
                break;
            };
            let Some(entry) = self.entries.get(&sandbox_id) else {
                continue;
            };
            self.order.push_back(sandbox_id);
            let eligible = entry.next_eligible_at.is_none_or(|due| now >= due);
            if eligible {
                drained.push(sandbox_id);
            }
        }
        if drained.is_empty() {
            return DrainLease::empty();
        }

        batch.next_generation = batch.next_generation.saturating_add(1);
        let generation = batch.next_generation;
        batch.active_generation = Some(generation);
        batch.live_ids.clear();
        batch.live_ids.extend_from_slice(&drained);
        drop(batch);

        DrainLease {
            id: DrainLeaseId(generation),
            ids: drained,
            active_batch: Some(Arc::clone(&self.active_batch)),
        }
    }

    /// Record a retryable failure, deferral, or alert-only outcome for a
    /// sandbox visited outside a drained batch (the periodic scan path).
    ///
    /// Doubles backoff from 60s up to 30m, transitions into the stuck state
    /// once when `consecutive_failures` reaches 10 (rearmed by
    /// [`Self::record_settled_or_clean`]), and places the sandbox at the back
    /// of `order`. If the queue is saturated and `sandbox_id` is untracked,
    /// returns [`FailureOutcome::UntrackedOverflow`] without inserting it or
    /// disturbing tracked entries.
    pub(super) fn record_failure(&mut self, sandbox_id: SandboxId, now: Instant) -> FailureOutcome {
        let len = self.entries.len();
        let (entry, inserted) = match self.entries.entry(sandbox_id) {
            Entry::Occupied(occupied) => (occupied.into_mut(), false),
            Entry::Vacant(vacant) => {
                if len >= self.capacity {
                    attempt_disk_sweep_queue_overflow();
                    return FailureOutcome::UntrackedOverflow;
                }
                (vacant.insert(QueueEntry::default()), true)
            }
        };
        entry.consecutive_failures = entry.consecutive_failures.saturating_add(1);
        let consecutive_failures = entry.consecutive_failures;
        entry.next_eligible_at = Some(now + backoff_for_failures(consecutive_failures));

        let entered_stuck = consecutive_failures == STUCK_FAILURE_THRESHOLD;
        if entered_stuck {
            attempt_disk_sweep_stuck();
        }

        if inserted {
            self.order.push_back(sandbox_id);
        } else if self.order.back() != Some(&sandbox_id) {
            self.order.retain(|id| *id != sandbox_id);
            self.order.push_back(sandbox_id);
        }

        FailureOutcome::Recorded {
            consecutive_failures,
            entered_stuck,
        }
    }

    /// Lease-scoped counterpart to [`Self::record_failure`] for ids obtained
    /// from [`Self::drain_eligible`].
    ///
    /// Checks `lease_id` against the active batch generation and verifies that
    /// `sandbox_id` is still an unsettled member of that drained batch. Stale
    /// or already-settled outcomes return [`FailureOutcome::StaleLease`]
    /// without creating a new entry or applying backoff to a freshly
    /// re-enqueued entry.
    pub(super) fn record_lease_failure(
        &mut self,
        lease_id: DrainLeaseId,
        sandbox_id: SandboxId,
        now: Instant,
    ) -> FailureOutcome {
        if !self.consume_lease_id(lease_id, sandbox_id) {
            return FailureOutcome::StaleLease;
        }
        self.record_failure(sandbox_id, now)
    }

    /// Reset backoff, rearm stuck alerts, and remove `sandbox_id` once every
    /// leftover is settled or no leftover remains.
    ///
    /// If `sandbox_id` belongs to the active drained batch, revokes its lease
    /// ownership so a late lease failure cannot resurrect or back off a fresh
    /// entry. Settling an undrained id never inserts anything into the active
    /// batch tracker.
    pub(super) fn record_settled_or_clean(&mut self, sandbox_id: SandboxId) {
        if self.entries.remove(&sandbox_id).is_some() {
            self.order.retain(|id| *id != sandbox_id);
        }
        let mut batch = self
            .active_batch
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if batch.active_generation.is_some() {
            batch.live_ids.retain(|id| *id != sandbox_id);
        }
    }

    /// Lease-scoped counterpart to [`Self::record_settled_or_clean`].
    ///
    /// Returns `true` if `lease_id` still owned `sandbox_id` and settled it,
    /// or `false` if the lease was stale or `sandbox_id` was already settled.
    pub(super) fn record_lease_settled_or_clean(
        &mut self,
        lease_id: DrainLeaseId,
        sandbox_id: SandboxId,
    ) -> bool {
        if !self.consume_lease_id(lease_id, sandbox_id) {
            return false;
        }
        if self.entries.remove(&sandbox_id).is_some() {
            self.order.retain(|id| *id != sandbox_id);
        }
        true
    }

    fn consume_lease_id(&self, lease_id: DrainLeaseId, sandbox_id: SandboxId) -> bool {
        let mut batch = self
            .active_batch
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if batch.active_generation != Some(lease_id.0) {
            return false;
        }
        let Some(pos) = batch.live_ids.iter().position(|id| *id == sandbox_id) else {
            return false;
        };
        batch.live_ids.swap_remove(pos);
        true
    }

    #[cfg(test)]
    pub(super) fn active_lease_live_ids_capacity(&self) -> usize {
        self.active_batch
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .live_ids
            .capacity()
    }

    #[cfg(test)]
    pub(super) fn is_tracked(&self, sandbox_id: SandboxId) -> bool {
        self.entries.contains_key(&sandbox_id)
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
