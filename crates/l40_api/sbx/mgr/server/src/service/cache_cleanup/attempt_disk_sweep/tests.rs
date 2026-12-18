use std::collections::BTreeSet;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use pplx_space_node_mgr_client::execution_fence::ExecutionFence;
use pplx_space_node_mgr_client::proto::{
    AttemptDiskState as WireState, DiscardAttemptDiskRequest, DiscardAttemptDiskResponse,
    InspectAttemptDiskRequest, InspectAttemptDiskResponse,
};
use pplx_space_sandbox_model::{SandboxActivationAttemptId, SandboxId};
use tonic::Status;

use super::super::attempt_disk_client::attempt_disk_node_client;
use super::AttemptDiskNodeClient;
use super::queue::{
    AttemptDiskSweepClock, AttemptDiskSweepQueue, EnqueueOutcome, FailureOutcome,
    backoff_for_failures,
};
use crate::btrfs_via_nodemgr::{AttemptDiskState, BtrfsViaNodemgrError};
use crate::node_manager_transport::fake::FakeNodeManager;

struct FakeClock {
    now: Mutex<Instant>,
}

impl FakeClock {
    fn new(start: Instant) -> Self {
        Self {
            now: Mutex::new(start),
        }
    }

    fn advance(&self, delta: Duration) -> Instant {
        let mut guard = self.now.lock().expect("clock lock");
        *guard += delta;
        *guard
    }
}

impl AttemptDiskSweepClock for FakeClock {
    fn now(&self) -> Instant {
        *self.now.lock().expect("clock lock")
    }
}

#[tokio::test(flavor = "current_thread")]
async fn node_manager_attempt_disk_client_routes_only_inspect_and_discard() {
    let attempt = uuid::Uuid::now_v7().to_string();
    let execution = SandboxActivationAttemptId::new();
    let fence = ExecutionFence::new(execution, None);
    let expected_fence: pplx_space_node_mgr_client::proto::ExecutionFence = fence.into();

    let inspect_attempt = attempt.clone();
    let discard_attempt = attempt.clone();
    let server = FakeNodeManager::default()
        .unary(
            "InspectAttemptDisk",
            move |request: InspectAttemptDiskRequest| {
                assert_eq!(request.sandbox_id, "sbx-sweep");
                assert_eq!(request.attempt_id, inspect_attempt);
                Ok(InspectAttemptDiskResponse {
                    state: WireState::Pending as i32,
                })
            },
        )
        .unary(
            "DiscardAttemptDisk",
            move |request: DiscardAttemptDiskRequest| {
                assert_eq!(request.sandbox_id, "sbx-sweep");
                assert_eq!(request.attempt_id, discard_attempt);
                assert_eq!(request.execution_fence, Some(expected_fence.clone()));
                Ok(DiscardAttemptDiskResponse { was_present: true })
            },
        )
        .serve();

    let connector = server.connector();
    let client = attempt_disk_node_client(&connector);

    assert_eq!(
        client
            .inspect_attempt_disk("sbx-sweep", &attempt)
            .await
            .unwrap(),
        AttemptDiskState::Pending
    );
    assert!(
        client
            .discard_attempt_disk("sbx-sweep", &attempt, fence)
            .await
            .unwrap()
    );
    assert_eq!(
        server.calls(),
        vec![
            "InspectAttemptDisk".to_owned(),
            "DiscardAttemptDisk".to_owned()
        ]
    );
}

#[tokio::test(flavor = "current_thread")]
async fn node_manager_attempt_disk_client_surfaces_refusal_status() {
    let attempt = uuid::Uuid::now_v7().to_string();
    let fence = ExecutionFence::new(SandboxActivationAttemptId::new(), None);
    let server = FakeNodeManager::default()
        .unary(
            "DiscardAttemptDisk",
            |_: DiscardAttemptDiskRequest| -> Result<DiscardAttemptDiskResponse, Status> {
                Err(Status::failed_precondition("rootfs bound in jail"))
            },
        )
        .serve();

    let connector = server.connector();
    let client = attempt_disk_node_client(&connector);
    let err = client
        .discard_attempt_disk("sbx-sweep", &attempt, fence)
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        BtrfsViaNodemgrError::Rpc {
            rpc: "DiscardAttemptDisk",
            status,
        } if status.code() == tonic::Code::FailedPrecondition
    ));
}

#[test]
fn queue_enforces_capacity_deduplicates_and_rejects_untracked_overflow_failures() {
    let clock = FakeClock::new(Instant::now());
    let mut queue = AttemptDiskSweepQueue::new();
    let mut ids = Vec::with_capacity(256);
    for _ in 0..256 {
        let id = SandboxId::new();
        assert_eq!(queue.enqueue(id), EnqueueOutcome::Enqueued);
        ids.push(id);
    }
    assert_eq!(queue.len(), 256);

    // Give a tracked entry explicit failure state to verify overflow does not disturb it.
    assert_eq!(
        queue.record_failure(ids[0], clock.now()),
        FailureOutcome::Recorded {
            consecutive_failures: 1,
            entered_stuck: false,
        }
    );
    let expected_due = Some(clock.now() + Duration::from_secs(60));

    // Re-enqueuing an existing id deduplicates without counting as overflow or resetting backoff.
    assert_eq!(queue.enqueue(ids[0]), EnqueueOutcome::AlreadyQueued);
    assert_eq!(queue.len(), 256);
    assert_eq!(queue.failure_count(ids[0]), 1);
    assert_eq!(queue.next_eligible_at(ids[0]), expected_due);

    // A distinct 257th id is dropped on enqueue and not tracked on failure.
    let overflow_id = SandboxId::new();
    assert_eq!(queue.enqueue(overflow_id), EnqueueOutcome::Overflow);
    assert_eq!(
        queue.record_failure(overflow_id, clock.now()),
        FailureOutcome::UntrackedOverflow
    );
    assert_eq!(queue.len(), 256);
    assert!(!queue.is_tracked(overflow_id));
    assert_eq!(queue.failure_count(overflow_id), 0);
    assert_eq!(queue.next_eligible_at(overflow_id), None);
    // Untracked ids remain eligible for periodic-scan visits (bounded by scan cadence).
    assert!(queue.is_eligible(overflow_id, clock.now()));

    // All 256 tracked entries remain intact and `overflow_id` never enters drains.
    assert_eq!(queue.failure_count(ids[0]), 1);
    assert_eq!(queue.next_eligible_at(ids[0]), expected_due);
    for id in &ids {
        assert!(queue.is_tracked(*id));
    }
    clock.advance(Duration::from_secs(60));
    let mut seen = BTreeSet::new();
    for _ in 0..32 {
        let batch = queue.drain_eligible(clock.now());
        assert_eq!(batch.len(), 8);
        for &id in batch.ids() {
            assert_ne!(id, overflow_id);
            seen.insert(id);
        }
    }
    assert_eq!(seen.len(), 256);
}

#[test]
fn queue_dropped_drain_remains_recoverable_and_does_not_leak_capacity() {
    let clock = FakeClock::new(Instant::now());

    // Capacity 1: dropping a drained batch unprocessed leaves the id recoverable,
    // and settling it later frees capacity so a new id is accepted.
    let mut single = AttemptDiskSweepQueue::with_limits(1, 8);
    let first_id = SandboxId::new();
    let replacement_id = SandboxId::new();
    assert_eq!(single.enqueue(first_id), EnqueueOutcome::Enqueued);
    assert_eq!(single.enqueue(replacement_id), EnqueueOutcome::Overflow);

    let abandoned = single.drain_eligible(clock.now());
    assert_eq!(abandoned.ids(), &[first_id]);
    drop(abandoned);

    assert_eq!(single.enqueue(first_id), EnqueueOutcome::AlreadyQueued);
    let redrained = single.drain_eligible(clock.now());
    assert_eq!(redrained.ids(), &[first_id]);
    single.record_settled_or_clean(first_id);
    drop(redrained);
    assert!(single.is_empty());

    assert_eq!(single.enqueue(replacement_id), EnqueueOutcome::Enqueued);
    assert_eq!(single.drain_eligible(clock.now()).ids(), &[replacement_id]);

    // Full queue (256): 32 abandoned drains of 8 must not wedge the queue or
    // drop backoff state, and settling re-drained entries frees capacity.
    let mut full = AttemptDiskSweepQueue::new();
    let mut ids = Vec::with_capacity(256);
    for _ in 0..256 {
        let id = SandboxId::new();
        assert_eq!(full.enqueue(id), EnqueueOutcome::Enqueued);
        ids.push(id);
    }
    assert_eq!(
        full.record_failure(ids[0], clock.now()),
        FailureOutcome::Recorded {
            consecutive_failures: 1,
            entered_stuck: false,
        }
    );
    clock.advance(Duration::from_secs(60));

    // Order is now ids[1..256] followed by ids[0]. Drop all 32 batches unprocessed.
    for _ in 0..32 {
        let batch = full.drain_eligible(clock.now());
        assert_eq!(batch.len(), 8);
        drop(batch);
    }
    assert_eq!(full.len(), 256);
    assert_eq!(full.failure_count(ids[0]), 1);

    // Every entry is still recoverable on the next cycle.
    let recovered = full.drain_eligible(clock.now());
    assert_eq!(recovered.ids(), &ids[1..9]);
    for &id in recovered.ids() {
        full.record_settled_or_clean(id);
    }
    drop(recovered);
    assert_eq!(full.len(), 248);

    // Freed slots accept new ids rather than rejecting them.
    for _ in 0..8 {
        assert_eq!(full.enqueue(SandboxId::new()), EnqueueOutcome::Enqueued);
    }
    assert_eq!(full.len(), 256);
}

#[test]
fn queue_blocks_overlapping_drains_and_recovers_rotated_ids_on_lease_drop() {
    let clock = FakeClock::new(Instant::now());
    let mut queue = AttemptDiskSweepQueue::new();
    let ids: Vec<SandboxId> = (0..10)
        .map(|_| {
            let id = SandboxId::new();
            assert_eq!(queue.enqueue(id), EnqueueOutcome::Enqueued);
            id
        })
        .collect();

    let first_lease = queue.drain_eligible(clock.now());
    assert_eq!(first_lease.ids(), &ids[..8]);

    // While the first lease is outstanding, overlapping drains return empty and
    // dropping an empty overlapping lease must not release the active lease.
    let overlap_1 = queue.drain_eligible(clock.now());
    assert!(overlap_1.is_empty());
    drop(overlap_1);
    let overlap_2 = queue.drain_eligible(clock.now());
    assert!(overlap_2.is_empty());
    drop(overlap_2);

    // Dropping the live lease without recording outcomes leaves all ids queued,
    // with the unrecorded drained batch rotated behind untouched eligible ids.
    drop(first_lease);
    assert_eq!(queue.len(), 10);

    let next_lease = queue.drain_eligible(clock.now());
    let expected: Vec<SandboxId> = ids[8..10].iter().chain(&ids[..6]).copied().collect();
    assert_eq!(next_lease.ids(), expected.as_slice());
}

#[test]
fn queue_settlement_tracking_is_scoped_to_drained_batch_and_bounded_at_eight() {
    let clock = FakeClock::new(Instant::now());
    let mut queue = AttemptDiskSweepQueue::new();
    let drained_a = SandboxId::new();
    let undrained_b = SandboxId::new();
    assert_eq!(queue.enqueue(drained_a), EnqueueOutcome::Enqueued);

    let lease = queue.drain_eligible(clock.now());
    assert_eq!(lease.ids(), &[drained_a]);
    assert!(queue.active_lease_live_ids_capacity() <= 8);

    // Settling undrained ids while holding a lease for A must not insert into
    // active-batch tracking or block a later periodic-scan failure for B.
    queue.record_settled_or_clean(undrained_b);
    for _ in 0..64 {
        queue.record_settled_or_clean(SandboxId::new());
    }
    assert!(queue.active_lease_live_ids_capacity() <= 8);

    assert_eq!(
        queue.record_failure(undrained_b, clock.now()),
        FailureOutcome::Recorded {
            consecutive_failures: 1,
            entered_stuck: false,
        }
    );
    assert!(queue.is_tracked(undrained_b));
    assert_eq!(queue.failure_count(undrained_b), 1);
    drop(lease);
}

#[test]
fn queue_lease_outcomes_reject_stale_failures_across_reenqueue_and_lease_drop() {
    let clock = FakeClock::new(Instant::now());
    let mut queue = AttemptDiskSweepQueue::new();
    let id = SandboxId::new();

    // Ordering (a): drain A, settle A, enqueue a fresh A while the lease is
    // live, then deliver a late failure from the old lease. The fresh entry
    // must receive no backoff.
    assert_eq!(queue.enqueue(id), EnqueueOutcome::Enqueued);
    let lease_a = queue.drain_eligible(clock.now());
    let lease_a_id = lease_a.id();
    assert_eq!(lease_a.ids(), &[id]);
    queue.record_settled_or_clean(id);
    assert!(!queue.is_tracked(id));

    assert_eq!(queue.enqueue(id), EnqueueOutcome::Enqueued);
    assert_eq!(
        queue.record_lease_failure(lease_a_id, id, clock.now()),
        FailureOutcome::StaleLease
    );
    assert!(queue.is_tracked(id));
    assert_eq!(queue.failure_count(id), 0);
    assert_eq!(queue.next_eligible_at(id), None);
    assert!(queue.is_eligible(id, clock.now()));
    assert!(!queue.record_lease_settled_or_clean(lease_a_id, id));
    assert!(queue.is_tracked(id));
    drop(lease_a);

    // Ordering (b): drain A, settle A, drop the lease, then deliver a delayed
    // failure from that dropped lease. No entry may be recreated through Vacant.
    let lease_b = queue.drain_eligible(clock.now());
    let lease_b_id = lease_b.id();
    assert_ne!(lease_b_id, lease_a_id);
    assert_eq!(lease_b.ids(), &[id]);
    assert!(queue.record_lease_settled_or_clean(lease_b_id, id));
    assert!(!queue.is_tracked(id));
    assert!(queue.is_empty());
    drop(lease_b);

    assert_eq!(
        queue.record_lease_failure(lease_b_id, id, clock.now()),
        FailureOutcome::StaleLease
    );
    assert!(!queue.is_tracked(id));
    assert!(queue.is_empty());
    assert_eq!(queue.failure_count(id), 0);

    clock.advance(Duration::from_secs(60));
    assert!(queue.drain_eligible(clock.now()).is_empty());

    // Valid lease failure applies backoff and rejects a duplicate outcome under
    // the same lease.
    assert_eq!(queue.enqueue(id), EnqueueOutcome::Enqueued);
    let lease_c = queue.drain_eligible(clock.now());
    let lease_c_id = lease_c.id();
    assert_eq!(lease_c.ids(), &[id]);
    assert_eq!(
        queue.record_lease_failure(lease_c_id, id, clock.now()),
        FailureOutcome::Recorded {
            consecutive_failures: 1,
            entered_stuck: false,
        }
    );
    assert_eq!(
        queue.next_eligible_at(id),
        Some(clock.now() + Duration::from_secs(60))
    );
    assert_eq!(
        queue.record_lease_failure(lease_c_id, id, clock.now()),
        FailureOutcome::StaleLease
    );
    assert_eq!(queue.failure_count(id), 1);
    drop(lease_c);

    // Cross-generation routing: drop lease_d without an outcome, acquire
    // lease_e owning the same id, then deliver a stale outcome under lease_d's
    // id before lease_e's own failure. Removing the generation check would
    // allow lease_d to match lease_e's live_ids and fail this assertion.
    clock.advance(Duration::from_secs(60));
    let lease_d = queue.drain_eligible(clock.now());
    let lease_d_id = lease_d.id();
    assert_eq!(lease_d.ids(), &[id]);
    drop(lease_d);

    let lease_e = queue.drain_eligible(clock.now());
    let lease_e_id = lease_e.id();
    assert_ne!(lease_e_id, lease_d_id);
    assert_eq!(lease_e.ids(), &[id]);
    assert_eq!(
        queue.record_lease_failure(lease_d_id, id, clock.now()),
        FailureOutcome::StaleLease
    );
    assert_eq!(queue.failure_count(id), 1);
    assert_eq!(
        queue.record_lease_failure(lease_e_id, id, clock.now()),
        FailureOutcome::Recorded {
            consecutive_failures: 2,
            entered_stuck: false,
        }
    );
    assert_eq!(
        queue.next_eligible_at(id),
        Some(clock.now() + Duration::from_secs(120))
    );
    drop(lease_e);
}

#[test]
#[should_panic(expected = "drain_cap (9) must not exceed DRAIN_CAP_PER_TICK (8)")]
fn queue_with_limits_rejects_drain_cap_above_eight() {
    let _ = AttemptDiskSweepQueue::with_limits(256, 9);
}

#[test]
fn queue_record_failure_tracks_unknown_id_when_capacity_available_and_drains_after_backoff() {
    let clock = FakeClock::new(Instant::now());
    let mut queue = AttemptDiskSweepQueue::new();
    let unknown_id = SandboxId::new();

    assert_eq!(
        queue.record_failure(unknown_id, clock.now()),
        FailureOutcome::Recorded {
            consecutive_failures: 1,
            entered_stuck: false,
        }
    );
    assert_eq!(queue.len(), 1);
    assert!(queue.is_tracked(unknown_id));
    assert_eq!(queue.failure_count(unknown_id), 1);
    assert!(!queue.is_eligible(unknown_id, clock.now()));

    // Not drained before the 60s initial backoff expires.
    clock.advance(Duration::from_secs(59));
    assert!(queue.drain_eligible(clock.now()).is_empty());

    // Once 60s elapses, the newly tracked id drains normally.
    clock.advance(Duration::from_secs(1));
    assert!(queue.is_eligible(unknown_id, clock.now()));
    assert_eq!(queue.drain_eligible(clock.now()).ids(), &[unknown_id]);
}

#[test]
fn queue_drains_at_most_eight_and_rotates_backed_off_entries_behind_untouched_ids() {
    let clock = FakeClock::new(Instant::now());
    let mut queue = AttemptDiskSweepQueue::new();

    // Put two backed-off ids ahead of 10 eligible ids.
    let backed_off_1 = SandboxId::new();
    let backed_off_2 = SandboxId::new();
    assert_eq!(queue.enqueue(backed_off_1), EnqueueOutcome::Enqueued);
    assert_eq!(queue.enqueue(backed_off_2), EnqueueOutcome::Enqueued);
    assert_eq!(
        queue.record_failure(backed_off_1, clock.now()),
        FailureOutcome::Recorded {
            consecutive_failures: 1,
            entered_stuck: false,
        }
    );
    assert_eq!(
        queue.record_failure(backed_off_2, clock.now()),
        FailureOutcome::Recorded {
            consecutive_failures: 1,
            entered_stuck: false,
        }
    );

    let mut eligible = Vec::new();
    for _ in 0..10 {
        let id = SandboxId::new();
        assert_eq!(queue.enqueue(id), EnqueueOutcome::Enqueued);
        eligible.push(id);
    }

    // First drain skips the two backed-off ids (rotating them behind all untouched
    // eligible ids) and caps the batch at 8.
    let first = queue.drain_eligible(clock.now());
    assert_eq!(first.len(), 8);
    assert_eq!(first.ids(), &eligible[..8]);
    for &id in first.ids() {
        queue.record_settled_or_clean(id);
    }
    drop(first);

    // Before 60s elapses, backed-off ids stay ineligible.
    clock.advance(Duration::from_secs(59));
    assert!(!queue.is_eligible(backed_off_1, clock.now()));
    assert!(!queue.is_eligible(backed_off_2, clock.now()));

    // Advance to 60s BEFORE the second drain so backed-off ids are due too:
    // the untouched eligible ids must still drain ahead of them, proving rotation.
    clock.advance(Duration::from_secs(1));
    assert!(queue.is_eligible(backed_off_1, clock.now()));
    assert!(queue.is_eligible(backed_off_2, clock.now()));

    let second = queue.drain_eligible(clock.now());
    assert_eq!(
        second.ids(),
        &[eligible[8], eligible[9], backed_off_1, backed_off_2]
    );
}

#[test]
fn queue_backoff_doubles_to_ceiling_fires_stuck_once_at_ten_and_rearms_on_clean() {
    assert_eq!(backoff_for_failures(1), Duration::from_secs(60));
    assert_eq!(backoff_for_failures(2), Duration::from_secs(120));
    assert_eq!(backoff_for_failures(3), Duration::from_secs(240));
    assert_eq!(backoff_for_failures(4), Duration::from_secs(480));
    assert_eq!(backoff_for_failures(5), Duration::from_secs(960));
    assert_eq!(backoff_for_failures(6), Duration::from_secs(1800));
    assert_eq!(backoff_for_failures(10), Duration::from_secs(1800));
    assert_eq!(backoff_for_failures(u32::MAX), Duration::from_secs(1800));

    let clock = FakeClock::new(Instant::now());
    let mut queue = AttemptDiskSweepQueue::new();
    let id = SandboxId::new();
    assert_eq!(queue.enqueue(id), EnqueueOutcome::Enqueued);

    let expected_backoffs = [
        Duration::from_secs(60),
        Duration::from_secs(120),
        Duration::from_secs(240),
        Duration::from_secs(480),
        Duration::from_secs(960),
        Duration::from_secs(1800),
        Duration::from_secs(1800),
        Duration::from_secs(1800),
        Duration::from_secs(1800),
        Duration::from_secs(1800),
        Duration::from_secs(1800),
    ];

    for (idx, expected_delay) in expected_backoffs.iter().enumerate() {
        let attempt = u32::try_from(idx + 1).unwrap();
        let drained = queue.drain_eligible(clock.now());
        assert_eq!(drained.ids(), &[id], "attempt {attempt}");
        let outcome = queue.record_lease_failure(drained.id(), id, clock.now());
        drop(drained);
        let expected_stuck = attempt == 10;
        assert_eq!(
            outcome,
            FailureOutcome::Recorded {
                consecutive_failures: attempt,
                entered_stuck: expected_stuck,
            },
            "failure transition at attempt {attempt}"
        );
        assert_eq!(
            queue.next_eligible_at(id),
            Some(clock.now() + *expected_delay)
        );
        // Re-enqueue while backed off must preserve backoff state.
        assert_eq!(queue.enqueue(id), EnqueueOutcome::AlreadyQueued);
        assert_eq!(queue.failure_count(id), attempt);
        assert!(!queue.is_eligible(id, clock.now()));

        clock.advance(*expected_delay - Duration::from_secs(1));
        assert!(!queue.is_eligible(id, clock.now()));
        clock.advance(Duration::from_secs(1));
        assert!(queue.is_eligible(id, clock.now()));
    }

    // Explicitly pin transitions around 9, 10, 11 after reset/rearm as well.
    queue.record_settled_or_clean(id);
    assert!(queue.is_empty());
    assert_eq!(queue.failure_count(id), 0);
    assert_eq!(queue.enqueue(id), EnqueueOutcome::Enqueued);
    assert!(queue.is_eligible(id, clock.now()));
    let lease = queue.drain_eligible(clock.now());
    assert_eq!(lease.ids(), &[id]);

    for attempt in 1..=8 {
        assert_eq!(
            queue.record_failure(id, clock.now()),
            FailureOutcome::Recorded {
                consecutive_failures: attempt,
                entered_stuck: false,
            }
        );
    }
    assert_eq!(
        queue.record_failure(id, clock.now()),
        FailureOutcome::Recorded {
            consecutive_failures: 9,
            entered_stuck: false,
        }
    );
    assert_eq!(
        queue.record_failure(id, clock.now()),
        FailureOutcome::Recorded {
            consecutive_failures: 10,
            entered_stuck: true,
        }
    );
    assert_eq!(
        queue.record_failure(id, clock.now()),
        FailureOutcome::Recorded {
            consecutive_failures: 11,
            entered_stuck: false,
        }
    );
    drop(lease);
}
