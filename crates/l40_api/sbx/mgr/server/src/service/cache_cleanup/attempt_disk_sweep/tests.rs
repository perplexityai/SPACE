use std::collections::BTreeSet;
use std::fs;
use std::path::Path;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use pplx_space_node_mgr_client::execution_fence::ExecutionFence;
use pplx_space_node_mgr_client::proto::{
    AttemptDiskState as WireState, DiscardAttemptDiskRequest, DiscardAttemptDiskResponse,
    InspectAttemptDiskRequest, InspectAttemptDiskResponse,
};
use pplx_space_sandbox_model::{SandboxActivationAttemptId, SandboxId};
use tonic::Status;

use super::queue::{
    AttemptDiskSweepClock, AttemptDiskSweepQueue, EnqueueOutcome, FailureOutcome,
    backoff_for_failures,
};
use super::{AttemptDiskNodeClient, NodeManagerAttemptDiskClient};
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

fn collect_rs_files(dir: &Path, root: &Path, out: &mut Vec<(String, String)>) {
    let mut entries: Vec<_> = fs::read_dir(dir)
        .expect("read sweep directory")
        .map(|entry| entry.expect("dir entry").path())
        .collect();
    entries.sort();
    for path in entries {
        if path.is_dir() {
            collect_rs_files(&path, root, out);
        } else if path.extension().and_then(|ext| ext.to_str()) == Some("rs") {
            let rel = path
                .strip_prefix(root)
                .expect("relative sweep path")
                .to_string_lossy()
                .replace('\\', "/");
            if rel == "attempt_disk_sweep/tests.rs" {
                continue;
            }
            let content = fs::read_to_string(&path).expect("read sweep source");
            out.push((rel, content));
        }
    }
}

fn declared_submodules(source: &str) -> Vec<&str> {
    source
        .lines()
        .filter_map(|line| {
            let trimmed = line.trim();
            let rest = trimmed
                .strip_prefix("mod ")
                .or_else(|| trimmed.strip_prefix("pub mod "))
                .or_else(|| trimmed.strip_prefix("pub(super) mod "))
                .or_else(|| trimmed.strip_prefix("pub(crate) mod "))?;
            let name = rest.strip_suffix(';')?;
            if name == "tests" { None } else { Some(name) }
        })
        .collect()
}

/// Structural guard: no file in the leftover attempt-disk sweep may mention or
/// invoke the named btrfs snapshot delete RPC.
#[test]
fn sweep_module_never_references_delete_btrfs_snapshot() {
    let embedded: [(&str, &str); 2] = [
        (
            "attempt_disk_sweep.rs",
            include_str!("../attempt_disk_sweep.rs"),
        ),
        ("attempt_disk_sweep/queue.rs", include_str!("queue.rs")),
    ];
    let embedded_names: BTreeSet<&str> = embedded.iter().map(|(name, _)| *name).collect();

    // Even in hermetic test sandboxes without source runfiles, every non-test
    // submodule declared in `attempt_disk_sweep.rs` must be listed in `embedded`.
    for submod in declared_submodules(embedded[0].1) {
        let expected = format!("attempt_disk_sweep/{submod}.rs");
        assert!(
            embedded_names.contains(expected.as_str()),
            "submodule {expected} declared in attempt_disk_sweep.rs must be audited in this test"
        );
    }

    let mut all_sources: Vec<(String, String)> = embedded
        .into_iter()
        .map(|(name, src)| (name.to_owned(), src.to_owned()))
        .collect();

    // When the crate source tree is present on disk, recursively scan every
    // `.rs` file under `attempt_disk_sweep/` too so nothing can slip past.
    let cleanup_root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/service/cache_cleanup");
    let sweep_dir = cleanup_root.join("attempt_disk_sweep");
    if sweep_dir.is_dir() {
        let mut on_disk = Vec::new();
        collect_rs_files(&sweep_dir, &cleanup_root, &mut on_disk);
        for (rel, content) in on_disk {
            assert!(
                embedded_names.contains(rel.as_str()),
                "sweep source {rel} on disk must also be embedded in this structural test"
            );
            all_sources.push((rel, content));
        }
    }

    for (file, source) in all_sources {
        for forbidden in [
            "DeleteBtrfsSnapshot",
            "delete_btrfs_snapshot",
            "BtrfsDelete",
        ] {
            assert!(
                !source.contains(forbidden),
                "{file} must not reference {forbidden}"
            );
        }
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
    let client = NodeManagerAttemptDiskClient::new(&connector);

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
    let client = NodeManagerAttemptDiskClient::new(&connector);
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
        for id in batch {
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
    assert_eq!(abandoned, vec![first_id]);
    drop(abandoned);

    assert_eq!(single.enqueue(first_id), EnqueueOutcome::AlreadyQueued);
    let redrained = single.drain_eligible(clock.now());
    assert_eq!(redrained, vec![first_id]);
    single.record_settled_or_clean(first_id);
    assert!(single.is_empty());

    assert_eq!(single.enqueue(replacement_id), EnqueueOutcome::Enqueued);
    assert_eq!(single.drain_eligible(clock.now()), vec![replacement_id]);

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
    assert_eq!(recovered, ids[1..9]);
    for id in recovered {
        full.record_settled_or_clean(id);
    }
    assert_eq!(full.len(), 248);

    // Freed slots accept new ids rather than rejecting them.
    for _ in 0..8 {
        assert_eq!(full.enqueue(SandboxId::new()), EnqueueOutcome::Enqueued);
    }
    assert_eq!(full.len(), 256);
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
    assert_eq!(first, eligible[..8]);
    for id in &first {
        queue.record_settled_or_clean(*id);
    }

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
        second,
        vec![eligible[8], eligible[9], backed_off_1, backed_off_2]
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
        assert_eq!(drained, vec![id], "attempt {attempt}");
        let outcome = queue.record_failure(id, clock.now());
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
    assert_eq!(queue.drain_eligible(clock.now()), vec![id]);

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
}
