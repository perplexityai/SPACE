use std::cell::RefCell;
use std::collections::BTreeSet;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use pplx_space_host_layout::paths::INTERNAL_OPERATION_SNAPSHOT_PREFIX;
use pplx_space_node_mgr_client::execution_fence::ExecutionFence;
use pplx_space_node_mgr_client::proto::{
    AttemptDiskState as WireState, DiscardAttemptDiskRequest, DiscardAttemptDiskResponse,
    InspectAttemptDiskRequest, InspectAttemptDiskResponse,
};
use pplx_space_sandbox_model::{SandboxActivationAttemptId, SandboxCleanupEpisodeId, SandboxId};
use pplx_space_sbx_mgr_store::state::SandboxState;
use tonic::Status;

use super::super::attempt_disk_client::attempt_disk_node_client;
use super::queue::{
    AttemptDiskSweepClock, AttemptDiskSweepQueue, EnqueueOutcome, FailureOutcome,
    backoff_for_failures,
};
use super::{
    AttemptDiskEntry, AttemptDiskNodeClient, DurableProof, attempt_entry_present_on_relist,
    dir_has_encrypted_disk_marker, list_attempt_disks, parse_attempt_disk_name,
    verify_attempt_disk_durable_proof,
};
use crate::btrfs_via_nodemgr::{AttemptDiskState, BtrfsViaNodemgrError};
use crate::db::fixture::{TraceEvent, TraceEventCodes, params};
use crate::metrics::sandbox::worker::AttemptDiskSweepReason;
use crate::node_manager_transport::fake::FakeNodeManager;
use crate::service::tests::service_tests::insert_test_sandbox;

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

fn attempt_dir_name(attempt_id: &str) -> String {
    format!("{INTERNAL_OPERATION_SNAPSHOT_PREFIX}restore-upgrade-{attempt_id}")
}

#[test]
fn discovery_parses_canonical_attempt_names_lists_sorted_and_detects_encrypted_markers() {
    let valid_a = "0193d1f4-6a2b-7c3d-8e4f-0123456789aa";
    let valid_b = "0193d1f4-6a2b-7c3d-8e4f-0123456789ab";
    let name_a = attempt_dir_name(valid_a);
    let name_b = attempt_dir_name(valid_b);

    assert_eq!(parse_attempt_disk_name(&name_a), Some(valid_a));
    assert_eq!(parse_attempt_disk_name("user-snapshot-1"), None);
    assert_eq!(
        parse_attempt_disk_name(&format!(
            "{INTERNAL_OPERATION_SNAPSHOT_PREFIX}other-{valid_a}"
        )),
        None
    );
    assert_eq!(
        parse_attempt_disk_name(&attempt_dir_name("not-a-uuid")),
        None
    );
    assert_eq!(
        parse_attempt_disk_name(&attempt_dir_name(&valid_a.to_ascii_uppercase())),
        None
    );
    assert_eq!(
        parse_attempt_disk_name(&attempt_dir_name("0193d1f46a2b7c3d8e4f0123456789aa")),
        None
    );

    let tmp = tempfile::tempdir().unwrap();
    let snaps = tmp.path().join("snapshots");
    assert_eq!(list_attempt_disks(&snaps).unwrap(), Vec::new());

    std::fs::create_dir_all(snaps.join(&name_b)).unwrap();
    std::fs::create_dir_all(snaps.join(&name_a)).unwrap();
    std::fs::create_dir_all(snaps.join("user-snap-1")).unwrap();
    std::fs::create_dir_all(snaps.join(format!(
        "{INTERNAL_OPERATION_SNAPSHOT_PREFIX}other-{valid_a}"
    )))
    .unwrap();

    assert_eq!(
        list_attempt_disks(&snaps).unwrap(),
        vec![
            AttemptDiskEntry {
                entry_name: name_a.clone(),
                attempt_id: valid_a.to_owned(),
            },
            AttemptDiskEntry {
                entry_name: name_b.clone(),
                attempt_id: valid_b.to_owned(),
            },
        ]
    );
    assert!(attempt_entry_present_on_relist(&snaps, &name_a).unwrap());
    std::fs::remove_dir_all(snaps.join(&name_a)).unwrap();
    assert!(!attempt_entry_present_on_relist(&snaps, &name_a).unwrap());

    let plain_dir = tmp.path().join("plain");
    std::fs::create_dir_all(&plain_dir).unwrap();
    std::fs::write(plain_dir.join("rootfs.ext4"), b"plain").unwrap();
    assert!(!dir_has_encrypted_disk_marker(&plain_dir).unwrap());

    let luks_dir = tmp.path().join("luks");
    std::fs::create_dir_all(&luks_dir).unwrap();
    std::fs::write(
        luks_dir.join(crate::rootfs_encryption::ROOTFS_COW_FILE),
        b"luks",
    )
    .unwrap();
    assert!(dir_has_encrypted_disk_marker(&luks_dir).unwrap());

    let cow_plain_dir = tmp.path().join("cow-plain");
    std::fs::create_dir_all(&cow_plain_dir).unwrap();
    std::fs::write(cow_plain_dir.join("cow.plain"), b"cow").unwrap();
    assert!(dir_has_encrypted_disk_marker(&cow_plain_dir).unwrap());
}

#[test]
fn discovery_fails_closed_on_symlinks_non_directories_and_missing_attempt_dirs() {
    use std::io::ErrorKind;
    use std::os::unix::fs::symlink;

    let tmp = tempfile::tempdir().unwrap();
    let valid_id = "0193d1f4-6a2b-7c3d-8e4f-0123456789aa";
    let entry_name = attempt_dir_name(valid_id);
    let real_target = tmp.path().join("real-target");
    std::fs::create_dir_all(&real_target).unwrap();

    // Symlinked snapshots root fails closed.
    let symlink_snaps = tmp.path().join("symlink-snaps");
    symlink(&real_target, &symlink_snaps).unwrap();
    assert_eq!(
        list_attempt_disks(&symlink_snaps).unwrap_err().kind(),
        ErrorKind::InvalidData
    );

    // Non-directory snapshots root fails closed.
    let file_snaps = tmp.path().join("file-snaps");
    std::fs::write(&file_snaps, b"not a dir").unwrap();
    assert_eq!(
        list_attempt_disks(&file_snaps).unwrap_err().kind(),
        ErrorKind::InvalidData
    );

    // Symlinked attempt entry (pointing to a real directory) fails closed.
    let snaps_with_symlink_entry = tmp.path().join("snaps-symlink-entry");
    std::fs::create_dir_all(&snaps_with_symlink_entry).unwrap();
    symlink(&real_target, snaps_with_symlink_entry.join(&entry_name)).unwrap();
    assert_eq!(
        list_attempt_disks(&snaps_with_symlink_entry)
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidData
    );

    // Dangling symlink attempt entry fails closed.
    let snaps_with_dangling = tmp.path().join("snaps-dangling-entry");
    std::fs::create_dir_all(&snaps_with_dangling).unwrap();
    symlink(
        tmp.path().join("does-not-exist"),
        snaps_with_dangling.join(&entry_name),
    )
    .unwrap();
    assert_eq!(
        list_attempt_disks(&snaps_with_dangling).unwrap_err().kind(),
        ErrorKind::InvalidData
    );

    // Non-directory (regular file) attempt entry fails closed.
    let snaps_with_file = tmp.path().join("snaps-file-entry");
    std::fs::create_dir_all(&snaps_with_file).unwrap();
    std::fs::write(snaps_with_file.join(&entry_name), b"not a dir").unwrap();
    assert_eq!(
        list_attempt_disks(&snaps_with_file).unwrap_err().kind(),
        ErrorKind::InvalidData
    );

    // Encrypted marker check fails closed on missing dir, symlinked dir,
    // dangling symlink, and regular file.
    assert_eq!(
        dir_has_encrypted_disk_marker(&tmp.path().join("missing-attempt"))
            .unwrap_err()
            .kind(),
        ErrorKind::NotFound
    );
    let symlink_attempt = tmp.path().join("symlink-attempt");
    symlink(&real_target, &symlink_attempt).unwrap();
    assert_eq!(
        dir_has_encrypted_disk_marker(&symlink_attempt)
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidData
    );
    let dangling_attempt = tmp.path().join("dangling-attempt");
    symlink(tmp.path().join("vanished-target"), &dangling_attempt).unwrap();
    assert_eq!(
        dir_has_encrypted_disk_marker(&dangling_attempt)
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidData
    );
    let file_attempt = tmp.path().join("file-attempt");
    std::fs::write(&file_attempt, b"not a dir").unwrap();
    assert_eq!(
        dir_has_encrypted_disk_marker(&file_attempt)
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidData
    );
}

#[test]
fn durable_proof_proves_unowned_stopped_and_suspended_with_execution_fence() {
    for state in [SandboxState::Stopped, SandboxState::Suspended] {
        let conn = crate::db::test_conn();
        let id = SandboxId::new().to_string();
        insert_test_sandbox(&conn, &id, state);
        let expected_fence = crate::db::read::sandbox_view(&conn, &id)
            .node_execution_fence()
            .unwrap()
            .expect("inserted sandbox must have an execution fence");

        assert_eq!(
            verify_attempt_disk_durable_proof(&conn, &id),
            DurableProof::Proven {
                execution_fence: expected_fence,
            },
            "state {state:?} must prove durable disuse"
        );
    }

    // Distinct previous_node_execution_id != current node_execution_id proves
    // and preserves both fence fields.
    {
        let conn = crate::db::test_conn();
        let id = SandboxId::new().to_string();
        insert_test_sandbox(&conn, &id, SandboxState::Stopped);
        let current = SandboxActivationAttemptId::new();
        let previous = SandboxActivationAttemptId::new();
        assert_ne!(current, previous);
        conn.raw()
            .execute(
                "UPDATE sandboxes SET node_execution_id = ?2, previous_node_execution_id = ?3 WHERE id = ?1",
                params![id, current.to_string(), previous.to_string()],
            )
            .unwrap();
        assert_eq!(
            verify_attempt_disk_durable_proof(&conn, &id),
            DurableProof::Proven {
                execution_fence: ExecutionFence::new(current, Some(previous)),
            }
        );
    }
}

#[test]
fn durable_proof_refuses_duplicate_previous_execution_fence_as_invalid_fence() {
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    insert_test_sandbox(&conn, &id, SandboxState::Stopped);
    let current = SandboxActivationAttemptId::new();
    conn.raw()
        .execute(
            "UPDATE sandboxes SET node_execution_id = ?2, previous_node_execution_id = ?2 WHERE id = ?1",
            params![id, current.to_string()],
        )
        .unwrap();

    assert!(matches!(
        verify_attempt_disk_durable_proof(&conn, &id),
        DurableProof::AlertOnly {
            reason: AttemptDiskSweepReason::InvalidFence,
            ..
        }
    ));
}

#[test]
fn durable_proof_refuses_restoring_non_idle_states_missing_row_intents_runtime_fields_and_missing_fence()
 {
    enum RowCase {
        State(SandboxState),
        MissingRow,
        CleanupStateOwned,
        CleanupCompletionSet,
        CleanupKeepFilesystemOnly(bool),
        RuntimeFieldsSet,
        MissingExecutionFence,
        MissingCurrentFenceWithPreviousSet,
    }

    let cases = [
        RowCase::State(SandboxState::Restoring),
        RowCase::State(SandboxState::Starting),
        RowCase::State(SandboxState::Started),
        RowCase::State(SandboxState::Paused),
        RowCase::State(SandboxState::Suspending),
        RowCase::State(SandboxState::Deleting),
        RowCase::State(SandboxState::Quarantined),
        RowCase::MissingRow,
        RowCase::CleanupStateOwned,
        RowCase::CleanupCompletionSet,
        RowCase::CleanupKeepFilesystemOnly(true),
        RowCase::CleanupKeepFilesystemOnly(false),
        RowCase::RuntimeFieldsSet,
        RowCase::MissingExecutionFence,
        RowCase::MissingCurrentFenceWithPreviousSet,
    ];

    for case in cases {
        let conn = crate::db::test_conn();
        let id = SandboxId::new().to_string();

        match case {
            RowCase::State(state) => insert_test_sandbox(&conn, &id, state),
            RowCase::MissingRow => {}
            RowCase::CleanupStateOwned => {
                insert_test_sandbox(&conn, &id, SandboxState::Stopping);
                conn.raw()
                    .execute(
                        "UPDATE sandboxes SET cleanup_state = 'required' WHERE id = ?1",
                        [&id],
                    )
                    .unwrap();
            }
            RowCase::CleanupCompletionSet => {
                insert_test_sandbox(&conn, &id, SandboxState::Stopped);
                crate::db::set_cleanup_intent(
                    &conn,
                    &id,
                    false,
                    crate::db::CleanupCompletion::DeleteRow,
                )
                .unwrap();
            }
            RowCase::CleanupKeepFilesystemOnly(keep) => {
                insert_test_sandbox(&conn, &id, SandboxState::Stopped);
                conn.raw()
                    .execute(
                        "UPDATE sandboxes SET cleanup_completion = NULL, cleanup_keep_filesystem = ?2 WHERE id = ?1",
                        params![id, i64::from(keep)],
                    )
                    .unwrap();
            }
            RowCase::RuntimeFieldsSet => {
                insert_test_sandbox(&conn, &id, SandboxState::Stopped);
                conn.raw()
                    .execute(
                        "UPDATE sandboxes SET spaced_host_pid = 4242 WHERE id = ?1",
                        [&id],
                    )
                    .unwrap();
            }
            RowCase::MissingExecutionFence => {
                insert_test_sandbox(&conn, &id, SandboxState::Stopped);
                conn.raw()
                    .execute(
                        "UPDATE sandboxes SET node_execution_id = NULL, previous_node_execution_id = NULL WHERE id = ?1",
                        [&id],
                    )
                    .unwrap();
            }
            RowCase::MissingCurrentFenceWithPreviousSet => {
                insert_test_sandbox(&conn, &id, SandboxState::Stopped);
                let prev = SandboxActivationAttemptId::new().to_string();
                conn.raw()
                    .execute(
                        "UPDATE sandboxes SET node_execution_id = NULL, previous_node_execution_id = ?2 WHERE id = ?1",
                        params![id, prev],
                    )
                    .unwrap();
            }
        }

        let proof = verify_attempt_disk_durable_proof(&conn, &id);
        assert!(
            matches!(
                proof,
                DurableProof::AlertOnly {
                    reason: AttemptDiskSweepReason::RowState,
                    ..
                }
            ),
            "expected AlertOnly/RowState, got {proof:?}"
        );
    }
}

#[test]
fn durable_proof_refuses_unknown_future_cleanup_completion_with_and_without_keep() {
    // Newer-binary regression: idle row with unknown cleanup_completion='future_kind'
    // and NULL cleanup_keep_filesystem must fail closed as AlertOnly/RowState,
    // even though `db::read::sandbox` collapses unknown cleanup_completion to None.
    for state in [SandboxState::Stopped, SandboxState::Suspended] {
        let conn = crate::db::test_conn();
        let id = SandboxId::new().to_string();
        insert_test_sandbox(&conn, &id, state);
        conn.raw()
            .execute(
                "UPDATE sandboxes SET cleanup_completion = 'future_kind', cleanup_keep_filesystem = NULL WHERE id = ?1",
                [&id],
            )
            .unwrap();

        let row = crate::db::read::sandbox(&conn, &id)
            .unwrap()
            .expect("inserted sandbox must exist");
        assert_eq!(row.cleanup_completion, None);
        assert_eq!(row.cleanup_keep_filesystem, None);

        assert!(
            matches!(
                verify_attempt_disk_durable_proof(&conn, &id),
                DurableProof::AlertOnly {
                    reason: AttemptDiskSweepReason::RowState,
                    ..
                }
            ),
            "unknown cleanup_completion with NULL keep in state {state:?} must refuse"
        );
    }

    // Unknown cleanup_completion with keep=true or keep=false also fails closed.
    for keep in [true, false] {
        let conn = crate::db::test_conn();
        let id = SandboxId::new().to_string();
        insert_test_sandbox(&conn, &id, SandboxState::Stopped);
        conn.raw()
            .execute(
                "UPDATE sandboxes SET cleanup_completion = 'future_kind', cleanup_keep_filesystem = ?2 WHERE id = ?1",
                params![id, i64::from(keep)],
            )
            .unwrap();

        assert!(
            matches!(
                verify_attempt_disk_durable_proof(&conn, &id),
                DurableProof::AlertOnly {
                    reason: AttemptDiskSweepReason::RowState,
                    ..
                }
            ),
            "unknown cleanup_completion with keep={keep} must refuse"
        );
    }
}

#[test]
fn durable_proof_refuses_all_known_cleanup_completions_with_null_keep_at_read_three() {
    const ALL_KNOWN_COMPLETIONS: [&str; 6] = [
        "mark_created",
        "mark_stopped",
        "mark_suspended",
        "mark_failed",
        "delete_row",
        "delete_pool_clone",
    ];

    for state in [SandboxState::Stopped, SandboxState::Suspended] {
        for completion in ALL_KNOWN_COMPLETIONS {
            let mut conn = crate::db::test_conn();
            let id = SandboxId::new().to_string();
            insert_test_sandbox(&conn, &id, state);
            conn.raw()
                .execute(
                    "UPDATE sandboxes SET cleanup_completion = ?2, cleanup_keep_filesystem = NULL WHERE id = ?1",
                    params![id, completion],
                )
                .unwrap();

            let row = crate::db::read::sandbox(&conn, &id)
                .unwrap()
                .expect("inserted sandbox must exist");
            assert!(
                row.cleanup_completion.is_some(),
                "expected known completion {completion} to decode as Some"
            );
            assert_eq!(row.cleanup_keep_filesystem, None);

            let (proof, recorded) = trace_durable_proof(&mut conn, &id);
            assert!(
                matches!(
                    proof,
                    DurableProof::AlertOnly {
                        reason: AttemptDiskSweepReason::RowState,
                        ..
                    }
                ),
                "known completion {completion} with NULL keep in state {state:?} must refuse, got {proof:?}"
            );
            let data_queries = strip_read_txn_envelope(&recorded);
            assert_eq!(
                data_queries.len(),
                3,
                "known completion {completion} with NULL keep in state {state:?} must refuse at read 3, got {data_queries:?}"
            );
        }
    }
}

#[test]
fn durable_proof_read_transaction_prevents_torn_reads_from_competing_connection() {
    struct InterleavedWrite {
        competing: crate::db::Connection,
        sandbox_id: String,
        select_count: usize,
        write_result: Option<crate::db::Result<bool>>,
    }

    thread_local! {
        static RACE: RefCell<Option<InterleavedWrite>> = const { RefCell::new(None) };
    }

    fn write_between_read_three_and_five(event: TraceEvent<'_>) {
        let TraceEvent::Stmt(_, sql) = event else {
            return;
        };
        if !strip_leading_sql_comments(sql)
            .is_ok_and(|trimmed| trimmed.to_ascii_uppercase().starts_with("SELECT"))
        {
            return;
        }
        RACE.with(|cell| {
            let mut slot = cell.borrow_mut();
            let Some(race) = slot.as_mut() else {
                return;
            };
            race.select_count += 1;
            // Fire right before read 5 executes (strictly after reads 3 and 4).
            if race.select_count == 5 {
                race.write_result = Some(crate::db::set_cleanup_intent(
                    &race.competing,
                    &race.sandbox_id,
                    false,
                    crate::db::CleanupCompletion::DeleteRow,
                ));
            }
        });
    }

    // 1. WAL mode (production journal mode): row starts at t=0 with unknown
    //    cleanup_completion='future_kind' and NULL keep. A competing connection
    //    commits set_cleanup_intent(DeleteRow, false) between reads 3 and 5
    //    without changing node_execution_id. Without Transaction::deferred, read
    //    3 collapses 'future_kind' to None and read 5 sees DeleteRow -> Ok(false)
    //    -> falsely returns Proven. With Transaction::deferred, read 5 reads the
    //    pinned t=0 snapshot and refuses as AlertOnly/RowState.
    {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("wal-race.db");
        crate::db::create_test_schema_on_disk(&db_path);
        let mut conn_a = crate::db::Connection::open_at(&db_path).unwrap();
        conn_a.pragma_update(None, "journal_mode", "WAL").unwrap();
        let id = SandboxId::new().to_string();
        insert_test_sandbox(&conn_a, &id, SandboxState::Stopped);
        conn_a
            .raw()
            .execute(
                "UPDATE sandboxes SET cleanup_completion = 'future_kind', cleanup_keep_filesystem = NULL WHERE id = ?1",
                [&id],
            )
            .unwrap();
        let original_exec = crate::db::read::sandbox(&conn_a, &id)
            .unwrap()
            .unwrap()
            .node_execution_id;

        let conn_b = crate::db::Connection::open_at(&db_path).unwrap();
        conn_b.busy_timeout(Duration::from_secs(2)).unwrap();
        RACE.with(|cell| {
            *cell.borrow_mut() = Some(InterleavedWrite {
                competing: conn_b,
                sandbox_id: id.clone(),
                select_count: 0,
                write_result: None,
            });
        });
        conn_a
            .trace_v2(
                TraceEventCodes::SQLITE_TRACE_STMT,
                Some(write_between_read_three_and_five),
            )
            .unwrap();
        let proof = verify_attempt_disk_durable_proof(&conn_a, &id);
        conn_a.trace_v2(TraceEventCodes::empty(), None).unwrap();
        let race = RACE.with(|cell| cell.borrow_mut().take()).unwrap();

        assert!(
            matches!(race.write_result, Some(Ok(true))),
            "expected competing WAL write between reads 3 and 5 to commit, got {:?}",
            race.write_result
        );
        let updated = crate::db::read::sandbox(&race.competing, &id)
            .unwrap()
            .unwrap();
        assert_eq!(
            updated.cleanup_completion,
            Some(crate::db::CleanupCompletion::DeleteRow)
        );
        assert_eq!(updated.cleanup_keep_filesystem, Some(false));
        assert_eq!(updated.node_execution_id, original_exec);

        assert!(
            matches!(
                proof,
                DurableProof::AlertOnly {
                    reason: AttemptDiskSweepReason::RowState,
                    ..
                }
            ),
            "WAL read transaction must keep read 5 on the t=0 snapshot and refuse, got {proof:?}"
        );
    }

    // 2. Rollback-journal mode: the competing writer attempting
    //    set_cleanup_intent(DeleteRow, false) between reads 3 and 5 is blocked
    //    with SQLITE_BUSY by the enclosing read transaction's SHARED lock.
    {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("rollback-race.db");
        crate::db::create_test_schema_on_disk(&db_path);
        let mut conn_a = crate::db::Connection::open_at(&db_path).unwrap();
        conn_a
            .pragma_update(None, "journal_mode", "DELETE")
            .unwrap();
        let id = SandboxId::new().to_string();
        insert_test_sandbox(&conn_a, &id, SandboxState::Stopped);

        let conn_b = crate::db::Connection::open_at(&db_path).unwrap();
        conn_b.busy_timeout(Duration::ZERO).unwrap();
        RACE.with(|cell| {
            *cell.borrow_mut() = Some(InterleavedWrite {
                competing: conn_b,
                sandbox_id: id.clone(),
                select_count: 0,
                write_result: None,
            });
        });
        conn_a
            .trace_v2(
                TraceEventCodes::SQLITE_TRACE_STMT,
                Some(write_between_read_three_and_five),
            )
            .unwrap();
        let proof = verify_attempt_disk_durable_proof(&conn_a, &id);
        conn_a.trace_v2(TraceEventCodes::empty(), None).unwrap();
        let race = RACE.with(|cell| cell.borrow_mut().take()).unwrap();

        assert!(
            matches!(proof, DurableProof::Proven { .. }),
            "rollback-journal read transaction must still return Proven on the clean row, got {proof:?}"
        );
        assert!(
            conn_a.raw().is_autocommit(),
            "durable proof must release its read transaction before returning"
        );

        match race.write_result {
            Some(Err(err)) => assert!(
                err.is_database_busy(),
                "expected competing writer to be blocked with SQLITE_BUSY, got {err}"
            ),
            other => panic!(
                "expected competing writer between reads 3 and 5 to be blocked by read txn, got {other:?}"
            ),
        }
    }
}

#[test]
fn durable_proof_redacts_restore_operation_storage_uri_in_refusal_detail() {
    // 1. Well-formed restore_storage_uri on a Restoring row -> AlertOnly/RowState
    //    reports presence only, never the URI.
    {
        let conn = crate::db::test_conn();
        let id = SandboxId::new().to_string();
        insert_test_sandbox(&conn, &id, SandboxState::Restoring);
        let secret_uri = "s3://tenant-secret-bucket/snap/restore-1?region=us-east-1";
        conn.raw()
            .execute(
                "UPDATE sandboxes SET restore_origin = 'remote', restore_phase = 'artifact_staging', restore_storage_uri = ?2 WHERE id = ?1",
                params![id, secret_uri],
            )
            .unwrap();

        match verify_attempt_disk_durable_proof(&conn, &id) {
            DurableProof::AlertOnly {
                reason: AttemptDiskSweepReason::RowState,
                detail,
            } => {
                assert!(
                    detail.contains("has_restore_operation=true"),
                    "expected presence marker in detail: {detail}"
                );
                assert!(
                    !detail.contains("s3://") && !detail.contains("tenant-secret-bucket"),
                    "restore_operation storage URI must not leak into refusal detail: {detail}"
                );
            }
            other => panic!("expected AlertOnly/RowState, got {other:?}"),
        }
    }

    // 2. Malformed restore_storage_uri (missing ?region=) -> decode fails via
    //    StorageUriParseError whose Display includes the raw URI, but
    //    DurableProof::DbError must never leak it.
    {
        let conn = crate::db::test_conn();
        let id = SandboxId::new().to_string();
        insert_test_sandbox(&conn, &id, SandboxState::Restoring);
        let malformed_secret_uri = "s3://tenant-secret-bucket/snap/malformed-no-region";
        conn.raw()
            .execute(
                "UPDATE sandboxes SET restore_origin = 'remote', restore_phase = 'artifact_staging', restore_storage_uri = ?2 WHERE id = ?1",
                params![id, malformed_secret_uri],
            )
            .unwrap();

        let Err(raw_err) = crate::db::read::sandbox(&conn, &id) else {
            panic!("malformed restore_storage_uri must fail row decode");
        };
        let raw_err = raw_err.to_string();
        assert!(
            raw_err.contains("tenant-secret-bucket"),
            "fixture must exercise a decode error whose Display contains the URI: {raw_err}"
        );

        match verify_attempt_disk_durable_proof(&conn, &id) {
            DurableProof::DbError(detail) => {
                assert!(
                    !detail.contains("s3://")
                        && !detail.contains("tenant-secret-bucket")
                        && !detail.contains("malformed-no-region"),
                    "malformed restore_storage_uri must not leak into DbError detail: {detail}"
                );
            }
            other => panic!("expected DbError for malformed restore_storage_uri, got {other:?}"),
        }
    }
}

#[test]
fn durable_proof_refuses_restore_scope_cleanup_episodes_and_encrypted_row() {
    // Restore transfer scope present -> AlertOnly / ScopePresent.
    {
        let conn = crate::db::test_conn();
        let id = SandboxId::new().to_string();
        insert_test_sandbox(&conn, &id, SandboxState::Stopped);
        assert!(
            crate::db::insert_restore_transfer_scope(
                &conn,
                &id,
                pplx_space_snapshot_model::TransferScopeId::new(),
                None,
                None,
                "/space/cache/.restore-staging",
            )
            .unwrap()
        );
        assert!(matches!(
            verify_attempt_disk_durable_proof(&conn, &id),
            DurableProof::AlertOnly {
                reason: AttemptDiskSweepReason::ScopePresent,
                ..
            }
        ));
    }

    // Cleanup episode naming the attempt AND unrelated cleanup episode -> AlertOnly / EpisodePresent.
    for names_attempt in [true, false] {
        let conn = crate::db::test_conn();
        let id = SandboxId::new().to_string();
        insert_test_sandbox(&conn, &id, SandboxState::Stopped);
        let prepared_clone_root = names_attempt.then(|| {
            format!(
                "/space/cache/{id}/snapshots/{}",
                attempt_dir_name(&uuid::Uuid::now_v7().to_string())
            )
        });
        let (completion, keep_filesystem, activation_state) = if names_attempt {
            ("delete_pool_clone", 0i64, "creating")
        } else {
            ("mark_stopped", 1i64, "restoring")
        };
        conn.raw()
            .execute(
                "INSERT INTO sandbox_cleanup_episodes (
                    sandbox_id, cleanup_id, completion, keep_filesystem, phase,
                    activation_state, created_at, prepared_clone_root
                 ) VALUES (?1, ?2, ?3, ?4, 'armed', ?5, 1700000000, ?6)",
                params![
                    id,
                    SandboxCleanupEpisodeId::new().to_string(),
                    completion,
                    keep_filesystem,
                    activation_state,
                    prepared_clone_root,
                ],
            )
            .unwrap();
        assert!(matches!(
            verify_attempt_disk_durable_proof(&conn, &id),
            DurableProof::AlertOnly {
                reason: AttemptDiskSweepReason::EpisodePresent,
                ..
            }
        ));
    }

    // Encrypted sandbox row -> AlertOnly / Encrypted.
    {
        let conn = crate::db::test_conn();
        let id = SandboxId::new().to_string();
        insert_test_sandbox(&conn, &id, SandboxState::Stopped);
        conn.raw()
            .execute(
                "UPDATE sandboxes SET volume_encryption = 1 WHERE id = ?1",
                [&id],
            )
            .unwrap();
        assert!(matches!(
            verify_attempt_disk_durable_proof(&conn, &id),
            DurableProof::AlertOnly {
                reason: AttemptDiskSweepReason::Encrypted,
                ..
            }
        ));
    }
}

fn strip_leading_sql_comments(sql: &str) -> Result<&str, String> {
    let mut trimmed = sql.trim_start();
    while let Some(after_open) = trimmed.strip_prefix("/*") {
        let Some((_, rest)) = after_open.split_once("*/") else {
            return Err(format!("unterminated leading SQL comment: {sql}"));
        };
        trimmed = rest.trim_start();
    }
    Ok(trimmed)
}

fn trace_durable_proof(
    conn: &mut crate::db::Connection,
    sandbox_id: &str,
) -> (DurableProof, Vec<String>) {
    thread_local! {
        static QUERIES: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
    }

    fn record_query(event: TraceEvent<'_>) {
        if let TraceEvent::Stmt(_, sql) = event {
            QUERIES.with(|cell| cell.borrow_mut().push(sql.to_owned()));
        }
    }

    QUERIES.with(|cell| cell.borrow_mut().clear());
    conn.trace_v2(TraceEventCodes::SQLITE_TRACE_STMT, Some(record_query))
        .unwrap();
    let proof = verify_attempt_disk_durable_proof(conn, sandbox_id);
    conn.trace_v2(TraceEventCodes::empty(), None).unwrap();
    let recorded = QUERIES.with(|cell| std::mem::take(&mut *cell.borrow_mut()));
    (proof, recorded)
}

fn strip_read_txn_envelope(recorded: &[String]) -> &[String] {
    assert!(
        recorded.len() >= 2,
        "expected BEGIN DEFERRED ... ROLLBACK envelope, got {recorded:?}"
    );
    assert!(
        recorded[0].trim().eq_ignore_ascii_case("BEGIN DEFERRED"),
        "expected first statement to be BEGIN DEFERRED, got {recorded:?}"
    );
    assert!(
        recorded
            .last()
            .unwrap()
            .trim()
            .eq_ignore_ascii_case("ROLLBACK"),
        "expected last statement to be ROLLBACK, got {recorded:?}"
    );
    &recorded[1..recorded.len() - 1]
}

#[derive(Debug, Eq, PartialEq)]
enum PkQueryViolation {
    NonSelect,
    PrepareFailed,
    UnexpectedPlanStep,
    MultipleSearches(usize),
    UnexpectedTable,
    NonPkEqualityPlan,
    NonSingleEqualityPredicate,
}

fn is_single_pk_equality_sql_shape(trimmed_sql: &str, table: &str, pk_col: &str) -> bool {
    let normalized = trimmed_sql
        .split_ascii_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_ascii_uppercase();
    let inner = if let Some(rest) = normalized
        .strip_prefix("SELECT EXISTS(")
        .or_else(|| normalized.strip_prefix("SELECT EXISTS ("))
    {
        let Some(unwrapped) = rest.strip_suffix(')') else {
            return false;
        };
        unwrapped.trim()
    } else {
        normalized.as_str()
    };

    let Some(after_select) = inner.strip_prefix("SELECT ") else {
        return false;
    };
    let table_upper = table.to_ascii_uppercase();
    let pk_upper = pk_col.to_ascii_uppercase();
    let suffix_p1 = format!(" FROM {table_upper} WHERE {pk_upper} = ?1");
    let suffix_anon = format!(" FROM {table_upper} WHERE {pk_upper} = ?");
    let Some(columns) = after_select
        .strip_suffix(&suffix_p1)
        .or_else(|| after_select.strip_suffix(&suffix_anon))
    else {
        return false;
    };

    let cols = columns.trim();
    !cols.is_empty()
        && cols
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b',' | b' '))
}

/// Validates that `sql` is a read-only `SELECT` whose SQLite query plan AND
/// SQL predicate are a single primary-key equality `SEARCH` on one of the three
/// expected TEXT-PK tables, rejecting table scans, ranges, secondary indexes,
/// `rowid` lookups, `IN (...)` multi-key predicates, and multiple seeks.
fn check_single_pk_equality_select(
    conn: &crate::db::Connection,
    sql: &str,
    bind_param: &str,
) -> Result<(), (PkQueryViolation, String)> {
    const EXPECTED_PK_TABLES: [(&str, &str); 3] = [
        ("sandbox_restore_transfer_scopes", "sandbox_id"),
        ("sandbox_cleanup_episodes", "sandbox_id"),
        ("sandboxes", "id"),
    ];

    let trimmed =
        strip_leading_sql_comments(sql).map_err(|msg| (PkQueryViolation::NonSelect, msg))?;
    let upper = trimmed.to_ascii_uppercase();
    if !upper.starts_with("SELECT") {
        return Err((
            PkQueryViolation::NonSelect,
            format!("non-SELECT statement: {sql}"),
        ));
    }

    let mut plan = conn
        .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
        .map_err(|e| {
            (
                PkQueryViolation::PrepareFailed,
                format!("prepare EXPLAIN QUERY PLAN failed ({e}): {sql}"),
            )
        })?;
    let details: Vec<String> = plan
        .query_map([bind_param], |row| row.get::<_, String>(3))
        .map_err(|e| {
            (
                PkQueryViolation::PrepareFailed,
                format!("execute EXPLAIN QUERY PLAN failed ({e}): {sql}"),
            )
        })?
        .map(|row| {
            row.map_err(|e| {
                (
                    PkQueryViolation::PrepareFailed,
                    format!("read plan row failed ({e}): {sql}"),
                )
            })
        })
        .collect::<Result<Vec<_>, _>>()?;

    let mut searches = Vec::new();
    let mut unexpected_steps = Vec::new();
    for detail in &details {
        if detail == "SCAN CONSTANT ROW" || detail == "SCALAR SUBQUERY 1" {
            continue;
        }
        if detail.starts_with("SEARCH ") {
            searches.push(detail.as_str());
            continue;
        }
        unexpected_steps.push(detail.as_str());
    }

    // Check multi-seek count before compound-wrapper steps so compound queries
    // like `UNION ALL` exercise the multiple-search violation directly.
    if searches.len() > 1 {
        return Err((
            PkQueryViolation::MultipleSearches(searches.len()),
            format!(
                "expected exactly one primary-key SEARCH, got {} ({details:?}): {sql}",
                searches.len()
            ),
        ));
    }
    if let Some(detail) = unexpected_steps.first() {
        return Err((
            PkQueryViolation::UnexpectedPlanStep,
            format!("unexpected query plan step ({detail}) in {details:?}: {sql}"),
        ));
    }
    if searches.len() != 1 {
        return Err((
            PkQueryViolation::MultipleSearches(searches.len()),
            format!(
                "expected exactly one primary-key SEARCH, got {} ({details:?}): {sql}",
                searches.len()
            ),
        ));
    }

    let search = searches[0];
    let rest = search.strip_prefix("SEARCH ").ok_or_else(|| {
        (
            PkQueryViolation::UnexpectedPlanStep,
            format!("malformed SEARCH step ({search}): {sql}"),
        )
    })?;
    let (table, using_clause) = rest.split_once(" USING ").ok_or_else(|| {
        (
            PkQueryViolation::UnexpectedPlanStep,
            format!("SEARCH step missing USING clause ({search}): {sql}"),
        )
    })?;

    let &(_, pk_col) = EXPECTED_PK_TABLES
        .iter()
        .find(|&&(expected_table, _)| expected_table == table)
        .ok_or_else(|| {
            (
                PkQueryViolation::UnexpectedTable,
                format!("SEARCH targeted unexpected table {table} ({search}): {sql}"),
            )
        })?;

    let mut pk_idx_stmt = conn
        .prepare(&format!("PRAGMA index_list({table})"))
        .map_err(|e| {
            (
                PkQueryViolation::PrepareFailed,
                format!("PRAGMA index_list({table}) failed: {e}"),
            )
        })?;
    let pk_indexes: Vec<String> = pk_idx_stmt
        .query_map([], |row| {
            Ok((row.get::<_, String>(1)?, row.get::<_, String>(3)?))
        })
        .map_err(|e| {
            (
                PkQueryViolation::PrepareFailed,
                format!("query index_list({table}) failed: {e}"),
            )
        })?
        .map(|row| {
            row.map_err(|e| {
                (
                    PkQueryViolation::PrepareFailed,
                    format!("read index_list({table}) failed: {e}"),
                )
            })
        })
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .filter_map(|(name, origin)| (origin == "pk").then_some(name))
        .collect();

    // All three audited tables have TEXT primary keys; do not exempt `rowid`.
    let mut allowed_clauses = vec![format!("PRIMARY KEY ({pk_col}=?)")];
    for idx in pk_indexes {
        allowed_clauses.push(format!("INDEX {idx} ({pk_col}=?)"));
        allowed_clauses.push(format!("COVERING INDEX {idx} ({pk_col}=?)"));
    }

    if !allowed_clauses
        .iter()
        .any(|allowed| allowed == using_clause)
    {
        return Err((
            PkQueryViolation::NonPkEqualityPlan,
            format!(
                "SEARCH is not a single primary-key equality lookup (got '{using_clause}', expected one of {allowed_clauses:?}): {sql}"
            ),
        ));
    }

    // EXPLAIN QUERY PLAN abbreviates `IN (...)` lists as `(pk=?)`; pin the
    // exact FROM/WHERE single-equality SQL shape alongside the PK-index plan.
    if !is_single_pk_equality_sql_shape(trimmed, table, pk_col) {
        return Err((
            PkQueryViolation::NonSingleEqualityPredicate,
            format!("SQL predicate is not a single-equality PK lookup on {table}.{pk_col}: {sql}"),
        ));
    }

    Ok(())
}

#[test]
fn durable_proof_db_budget_zero_queries_when_clean_and_at_most_five_pk_reads_zero_writes_per_leftover()
 {
    #[derive(Clone, Copy)]
    enum QueryBudget {
        Exact(usize),
        AtMost(usize),
    }

    let assert_pk_budget = |conn: &mut crate::db::Connection,
                            sandbox_id: &str,
                            expected: QueryBudget,
                            label: &str,
                            check_outcome: &dyn Fn(DurableProof)| {
        let (proof, recorded) = trace_durable_proof(conn, sandbox_id);
        check_outcome(proof);

        let data_queries = strip_read_txn_envelope(&recorded);
        match expected {
            QueryBudget::Exact(n) => assert_eq!(
                data_queries.len(),
                n,
                "{label}: expected exactly {n} PK reads, got {}: {data_queries:?}",
                data_queries.len()
            ),
            QueryBudget::AtMost(max) => assert!(
                !data_queries.is_empty() && data_queries.len() <= max,
                "{label}: expected 1..={max} PK reads, got {}: {data_queries:?}",
                data_queries.len()
            ),
        }
        for sql in data_queries {
            check_single_pk_equality_select(conn, sql, sandbox_id)
                .unwrap_or_else(|(kind, err)| panic!("{label}: {kind:?}: {err}"));
        }
    };

    let cache = tempfile::tempdir().unwrap();
    let mut conn = crate::db::test_conn();
    let clean_id = SandboxId::new().to_string();
    let leftover_id = SandboxId::new().to_string();
    let attempt = uuid::Uuid::now_v7().to_string();

    insert_test_sandbox(&conn, &clean_id, SandboxState::Stopped);
    insert_test_sandbox(&conn, &leftover_id, SandboxState::Stopped);

    // Mutation self-checks: assert the exact rejection reason for each mutant
    // so a prepare/syntax failure can never silently pass.
    let mutants: &[(&str, PkQueryViolation, &str)] = &[
        (
            "SELECT id FROM sandboxes WHERE id > ?1",
            PkQueryViolation::NonPkEqualityPlan,
            "indexed range query",
        ),
        (
            "SELECT sandbox_id FROM sandbox_restore_transfer_scopes WHERE transfer_scope_id = ?1",
            PkQueryViolation::NonPkEqualityPlan,
            "secondary index query",
        ),
        (
            "SELECT id FROM sandboxes WHERE id = ?1 UNION ALL SELECT id FROM sandboxes WHERE id = ?1",
            PkQueryViolation::MultipleSearches(2),
            "multi-seek UNION ALL query",
        ),
        (
            "SELECT id FROM sandboxes WHERE template = ?1",
            PkQueryViolation::UnexpectedPlanStep,
            "table scan query",
        ),
        (
            "SELECT id FROM sandboxes WHERE id IN (?1, 'other')",
            PkQueryViolation::NonSingleEqualityPredicate,
            "single-parameter IN list on PK",
        ),
        (
            "SELECT id FROM sandboxes WHERE rowid IN (1, length(?1))",
            PkQueryViolation::NonPkEqualityPlan,
            "rowid IN list",
        ),
        (
            "UPDATE sandboxes SET state = 'stopped' WHERE id = ?1",
            PkQueryViolation::NonSelect,
            "write statement",
        ),
    ];
    for &(mutant_sql, ref expected_violation, label) in mutants {
        let (actual_violation, msg) =
            check_single_pk_equality_select(&conn, mutant_sql, &leftover_id)
                .expect_err(&format!("{label} must fail PK-equality validator"));
        assert_eq!(
            &actual_violation, expected_violation,
            "{label}: unexpected violation reason ({msg})"
        );
    }

    let clean_snaps = cache.path().join(&clean_id).join("snapshots");
    std::fs::create_dir_all(clean_snaps.join("user-snap-1")).unwrap();
    std::fs::create_dir_all(
        clean_snaps.join("d-operation-other-0193d1f4-6a2b-7c3d-8e4f-000000000001"),
    )
    .unwrap();

    let leftover_snaps = cache.path().join(&leftover_id).join("snapshots");
    std::fs::create_dir_all(leftover_snaps.join(attempt_dir_name(&attempt))).unwrap();

    // 1. Clean sandbox discovery pin: here `list_attempt_disks` does not accept
    //    a DB handle, so this zero-query pin becomes meaningful end-to-end only
    //    when 3b-2 wires the full per-sandbox sweep pass (which must keep it
    //    pinned on the wired pass).
    thread_local! {
        static CLEAN_QUERIES: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
    }
    fn record_clean_query(event: TraceEvent<'_>) {
        if let TraceEvent::Stmt(_, sql) = event {
            CLEAN_QUERIES.with(|cell| cell.borrow_mut().push(sql.to_owned()));
        }
    }
    CLEAN_QUERIES.with(|cell| cell.borrow_mut().clear());
    conn.trace_v2(TraceEventCodes::SQLITE_TRACE_STMT, Some(record_clean_query))
        .unwrap();
    let clean_entries = list_attempt_disks(&clean_snaps).unwrap();
    conn.trace_v2(TraceEventCodes::empty(), None).unwrap();
    assert!(clean_entries.is_empty());
    CLEAN_QUERIES.with(|cell| assert!(cell.borrow().is_empty()));

    // 2. Candidate-Proven path: exactly 5 single-PK-equality reads, 0 writes.
    let leftover_entries = list_attempt_disks(&leftover_snaps).unwrap();
    assert_eq!(leftover_entries.len(), 1);
    assert_pk_budget(
        &mut conn,
        &leftover_id,
        QueryBudget::Exact(5),
        "proven",
        &|proof| {
            assert!(
                matches!(proof, DurableProof::Proven { .. }),
                "got {proof:?}"
            );
        },
    );

    // 3. Early refusal paths stay at <= 4 single-PK-equality reads (0 writes).
    // 3a. ScopePresent (<= 1 PK read).
    let scope_id = SandboxId::new().to_string();
    insert_test_sandbox(&conn, &scope_id, SandboxState::Stopped);
    assert!(
        crate::db::insert_restore_transfer_scope(
            &conn,
            &scope_id,
            pplx_space_snapshot_model::TransferScopeId::new(),
            None,
            None,
            "/space/cache/.restore-staging",
        )
        .unwrap()
    );
    assert_pk_budget(
        &mut conn,
        &scope_id,
        QueryBudget::AtMost(1),
        "scope_present",
        &|proof| {
            assert!(
                matches!(
                    proof,
                    DurableProof::AlertOnly {
                        reason: AttemptDiskSweepReason::ScopePresent,
                        ..
                    }
                ),
                "got {proof:?}"
            );
        },
    );

    // 3b. EpisodePresent (<= 2 PK reads).
    let episode_id = SandboxId::new().to_string();
    insert_test_sandbox(&conn, &episode_id, SandboxState::Stopped);
    conn.raw()
        .execute(
            "INSERT INTO sandbox_cleanup_episodes (
                sandbox_id, cleanup_id, completion, keep_filesystem, phase,
                activation_state, created_at, prepared_clone_root
             ) VALUES (?1, ?2, 'mark_stopped', 1, 'armed', 'restoring', 1700000000, NULL)",
            params![episode_id, SandboxCleanupEpisodeId::new().to_string()],
        )
        .unwrap();
    assert_pk_budget(
        &mut conn,
        &episode_id,
        QueryBudget::AtMost(2),
        "episode_present",
        &|proof| {
            assert!(
                matches!(
                    proof,
                    DurableProof::AlertOnly {
                        reason: AttemptDiskSweepReason::EpisodePresent,
                        ..
                    }
                ),
                "got {proof:?}"
            );
        },
    );

    // 3c. MissingRow (<= 3 PK reads).
    let missing_id = SandboxId::new().to_string();
    assert_pk_budget(
        &mut conn,
        &missing_id,
        QueryBudget::AtMost(3),
        "missing_row",
        &|proof| {
            assert!(
                matches!(
                    proof,
                    DurableProof::AlertOnly {
                        reason: AttemptDiskSweepReason::RowState,
                        ..
                    }
                ),
                "got {proof:?}"
            );
        },
    );

    // 3d. Encrypted (<= 3 PK reads).
    let encrypted_id = SandboxId::new().to_string();
    insert_test_sandbox(&conn, &encrypted_id, SandboxState::Stopped);
    conn.raw()
        .execute(
            "UPDATE sandboxes SET volume_encryption = 1 WHERE id = ?1",
            [&encrypted_id],
        )
        .unwrap();
    assert_pk_budget(
        &mut conn,
        &encrypted_id,
        QueryBudget::AtMost(3),
        "encrypted",
        &|proof| {
            assert!(
                matches!(
                    proof,
                    DurableProof::AlertOnly {
                        reason: AttemptDiskSweepReason::Encrypted,
                        ..
                    }
                ),
                "got {proof:?}"
            );
        },
    );

    // 3e. Non-idle / keep-only / missing-fence RowState (<= 3 PK reads).
    let keep_only_id = SandboxId::new().to_string();
    insert_test_sandbox(&conn, &keep_only_id, SandboxState::Stopped);
    conn.raw()
        .execute(
            "UPDATE sandboxes SET cleanup_completion = NULL, cleanup_keep_filesystem = 1 WHERE id = ?1",
            [&keep_only_id],
        )
        .unwrap();
    assert_pk_budget(
        &mut conn,
        &keep_only_id,
        QueryBudget::AtMost(3),
        "keep_only_row_state",
        &|proof| {
            assert!(
                matches!(
                    proof,
                    DurableProof::AlertOnly {
                        reason: AttemptDiskSweepReason::RowState,
                        ..
                    }
                ),
                "got {proof:?}"
            );
        },
    );

    // 3f. Unknown cleanup_completion with keep set stops early at read 3 (<= 3 PK reads).
    let unknown_with_keep_id = SandboxId::new().to_string();
    insert_test_sandbox(&conn, &unknown_with_keep_id, SandboxState::Stopped);
    conn.raw()
        .execute(
            "UPDATE sandboxes SET cleanup_completion = 'future_kind', cleanup_keep_filesystem = 0 WHERE id = ?1",
            [&unknown_with_keep_id],
        )
        .unwrap();
    assert_pk_budget(
        &mut conn,
        &unknown_with_keep_id,
        QueryBudget::AtMost(3),
        "unknown_completion_with_keep",
        &|proof| {
            assert!(
                matches!(
                    proof,
                    DurableProof::AlertOnly {
                        reason: AttemptDiskSweepReason::RowState,
                        ..
                    }
                ),
                "got {proof:?}"
            );
        },
    );

    // 3g. Duplicate previous execution fence -> InvalidFence (<= 4 PK reads).
    let invalid_fence_id = SandboxId::new().to_string();
    insert_test_sandbox(&conn, &invalid_fence_id, SandboxState::Stopped);
    let dup_exec = SandboxActivationAttemptId::new().to_string();
    conn.raw()
        .execute(
            "UPDATE sandboxes SET node_execution_id = ?2, previous_node_execution_id = ?2 WHERE id = ?1",
            params![invalid_fence_id, dup_exec],
        )
        .unwrap();
    assert_pk_budget(
        &mut conn,
        &invalid_fence_id,
        QueryBudget::AtMost(4),
        "invalid_fence",
        &|proof| {
            assert!(
                matches!(
                    proof,
                    DurableProof::AlertOnly {
                        reason: AttemptDiskSweepReason::InvalidFence,
                        ..
                    }
                ),
                "got {proof:?}"
            );
        },
    );

    // 4. Candidate-Proven caught by strict 5th read (unknown cleanup_completion
    //    with NULL keep): exactly 5 single-PK-equality reads, 0 writes.
    let unknown_null_keep_id = SandboxId::new().to_string();
    insert_test_sandbox(&conn, &unknown_null_keep_id, SandboxState::Stopped);
    conn.raw()
        .execute(
            "UPDATE sandboxes SET cleanup_completion = 'future_kind', cleanup_keep_filesystem = NULL WHERE id = ?1",
            [&unknown_null_keep_id],
        )
        .unwrap();
    assert_pk_budget(
        &mut conn,
        &unknown_null_keep_id,
        QueryBudget::Exact(5),
        "unknown_completion_null_keep",
        &|proof| {
            assert!(
                matches!(
                    proof,
                    DurableProof::AlertOnly {
                        reason: AttemptDiskSweepReason::RowState,
                        ..
                    }
                ),
                "got {proof:?}"
            );
        },
    );
}
