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
    AttemptDiskSweepClock, AttemptDiskSweepQueue, DRAIN_CAP_PER_TICK, INITIAL_BACKOFF, MAX_BACKOFF,
    QUEUE_CAPACITY, STUCK_FAILURE_THRESHOLD, backoff_for_failures,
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

/// Structural guard: the leftover attempt-disk sweep module must never mention
/// or invoke the named btrfs snapshot delete RPC.
#[test]
fn sweep_module_never_references_delete_btrfs_snapshot() {
    let sources = [
        (
            "attempt_disk_sweep.rs",
            include_str!("../attempt_disk_sweep.rs"),
        ),
        ("attempt_disk_sweep/queue.rs", include_str!("queue.rs")),
    ];
    for (file, source) in sources {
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
fn queue_enforces_capacity_overflow_metric_and_deduplicates() {
    let capture = pplx_space_metrics_emit::test_capture::capture_counters_guard();
    let mut queue = AttemptDiskSweepQueue::new();
    let mut ids = Vec::with_capacity(QUEUE_CAPACITY);
    for _ in 0..QUEUE_CAPACITY {
        let id = SandboxId::new();
        assert!(queue.enqueue(id));
        ids.push(id);
    }
    assert_eq!(queue.len(), QUEUE_CAPACITY);

    // Re-enqueuing an existing id deduplicates without counting as overflow.
    assert!(queue.enqueue(ids[0]));
    assert_eq!(queue.len(), QUEUE_CAPACITY);

    // A distinct 257th id is dropped and increments the overflow counter.
    let overflow_id = SandboxId::new();
    assert!(!queue.enqueue(overflow_id));
    assert_eq!(queue.len(), QUEUE_CAPACITY);

    let counters = capture.finish();
    let overflow_count = counters
        .iter()
        .filter(|counter| counter.name == "sandbox.worker.attempt_disk_sweep.queue_overflow")
        .count();
    assert_eq!(overflow_count, 1);
}

#[test]
fn queue_drains_at_most_eight_and_rotates_backed_off_entries_fairly() {
    let clock = FakeClock::new(Instant::now());
    let mut queue = AttemptDiskSweepQueue::new();

    // Put two backed-off ids ahead of 10 eligible ids.
    let backed_off_1 = SandboxId::new();
    let backed_off_2 = SandboxId::new();
    assert!(queue.enqueue(backed_off_1));
    assert!(queue.enqueue(backed_off_2));
    queue.record_failure(backed_off_1, clock.now());
    queue.record_failure(backed_off_2, clock.now());

    let mut eligible = Vec::new();
    for _ in 0..10 {
        let id = SandboxId::new();
        assert!(queue.enqueue(id));
        eligible.push(id);
    }

    // First drain skips the two backed-off ids (rotating them behind) and caps at 8.
    let first = queue.drain_eligible(clock.now());
    assert_eq!(first.len(), DRAIN_CAP_PER_TICK);
    assert_eq!(first, eligible[..8]);
    for id in &first {
        queue.record_settled_or_clean(*id);
    }

    // Second drain takes the remaining 2 eligible ids; the backed-off ids stay ineligible.
    let second = queue.drain_eligible(clock.now());
    assert_eq!(second, eligible[8..]);
    for id in &second {
        queue.record_settled_or_clean(*id);
    }

    // Before 60s elapses, backed-off entries remain ineligible.
    clock.advance(INITIAL_BACKOFF - Duration::from_secs(1));
    assert!(queue.drain_eligible(clock.now()).is_empty());

    // At 60s, backed-off entries become eligible in their rotated order.
    clock.advance(Duration::from_secs(1));
    let resumed = queue.drain_eligible(clock.now());
    assert_eq!(resumed, vec![backed_off_1, backed_off_2]);
}

#[test]
fn queue_backoff_doubles_to_ceiling_emits_stuck_at_ten_and_resets_on_clean() {
    assert_eq!(backoff_for_failures(1), Duration::from_secs(60));
    assert_eq!(backoff_for_failures(2), Duration::from_secs(120));
    assert_eq!(backoff_for_failures(3), Duration::from_secs(240));
    assert_eq!(backoff_for_failures(4), Duration::from_secs(480));
    assert_eq!(backoff_for_failures(5), Duration::from_secs(960));
    assert_eq!(backoff_for_failures(6), MAX_BACKOFF);
    assert_eq!(backoff_for_failures(10), MAX_BACKOFF);
    assert_eq!(backoff_for_failures(u32::MAX), MAX_BACKOFF);

    let capture = pplx_space_metrics_emit::test_capture::capture_counters_guard();
    let clock = FakeClock::new(Instant::now());
    let mut queue = AttemptDiskSweepQueue::new();
    let id = SandboxId::new();
    assert!(queue.enqueue(id));

    let expected_backoffs = [
        Duration::from_secs(60),
        Duration::from_secs(120),
        Duration::from_secs(240),
        Duration::from_secs(480),
        Duration::from_secs(960),
        MAX_BACKOFF,
        MAX_BACKOFF,
        MAX_BACKOFF,
        MAX_BACKOFF,
        MAX_BACKOFF,
        MAX_BACKOFF,
    ];

    for (idx, expected_delay) in expected_backoffs.iter().enumerate() {
        let drained = queue.drain_eligible(clock.now());
        assert_eq!(drained, vec![id], "attempt {}", idx + 1);
        let failures = queue.record_failure(id, clock.now());
        assert_eq!(failures, u32::try_from(idx + 1).unwrap());
        assert_eq!(
            queue.next_eligible_at(id),
            Some(clock.now() + *expected_delay)
        );
        // Re-enqueue while backed off must preserve backoff state.
        assert!(queue.enqueue(id));
        assert_eq!(queue.failure_count(id), failures);
        assert!(!queue.is_eligible(id, clock.now()));

        clock.advance(*expected_delay - Duration::from_secs(1));
        assert!(!queue.is_eligible(id, clock.now()));
        clock.advance(Duration::from_secs(1));
        assert!(queue.is_eligible(id, clock.now()));
    }

    let counters = capture.finish();
    let stuck_count = counters
        .iter()
        .filter(|counter| counter.name == "sandbox.worker.attempt_disk_sweep.stuck")
        .count();
    // 11 consecutive failures: failures 1..=9 emit 0 stuck alerts, failures 10 and 11 emit 2.
    assert_eq!(
        stuck_count,
        usize::try_from(expected_backoffs.len() as u32 - STUCK_FAILURE_THRESHOLD + 1).unwrap()
    );

    // Settling / clean resets backoff completely.
    queue.record_settled_or_clean(id);
    assert!(queue.is_empty());
    assert_eq!(queue.failure_count(id), 0);
    assert!(queue.enqueue(id));
    assert!(queue.is_eligible(id, clock.now()));
    assert_eq!(queue.drain_eligible(clock.now()), vec![id]);
}
