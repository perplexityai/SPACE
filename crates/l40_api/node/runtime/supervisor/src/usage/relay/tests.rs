use super::super::meter::Counters;
use super::*;
use pplx_space_sandbox_model::{SandboxActivationAttemptId, SandboxId};
use std::collections::VecDeque;
use std::sync::Mutex;
use uuid::Uuid;

/// Replies apply to finals. Periodic reports are accepted.
#[derive(Default)]
struct Peer {
    calls: Arc<Mutex<Vec<Report>>>,
    replies: Mutex<VecDeque<Option<Result<(), Code>>>>,
    latency: Duration,
}

impl Transport for Peer {
    async fn send(&self, report: Report) -> Result<(), Code> {
        let reply = if report.is_final {
            self.replies.lock().unwrap().pop_front()
        } else {
            None
        };
        self.calls.lock().unwrap().push(report);
        sleep(self.latency).await;
        match reply.unwrap_or(Some(Ok(()))) {
            Some(reply) => reply,
            None => {
                sleep(CALL).await;
                Err(Code::DeadlineExceeded)
            }
        }
    }
}

fn sample(is_final: bool) -> Observation {
    Observation {
        event_id: Uuid::now_v7(),
        observed_at: "2026-01-02T00:00:00.123456789Z".parse().unwrap(),
        sandbox: SandboxId::new(),
        execution: SandboxActivationAttemptId::new(),
        usage_owner_json: Some(r#"{"tenant_id":null,"metadata":{}}"#.into()),
        is_final,
        counters: Counters {
            counter_epoch: Uuid::now_v7(),
            segment_id: 2,
            cpu_usage_usec: Some(135),
            allocated_vcpu_ms: Some(840000),
            allocated_memory_mib_ms: Some(614400000),
            running_ms: 300000,
        },
    }
}

#[test]
fn verified_running_reaches_the_final_lane_with_its_original_owner() {
    use super::super::{Fact, Transition};
    let root = tempfile::tempdir().unwrap();
    let (sink, mut worker) = channels("local".into(), "worker".into());
    let meters = UsageMeters::at(root.path().to_owned(), Arc::new(sink));
    let id = SandboxId::new();
    let execution = SandboxActivationAttemptId::new();
    let path = root.path().join(id.to_string());
    std::fs::create_dir(&path).unwrap();
    for (name, value) in [
        ("cpu.max", "200000 100000"),
        ("memory.max", "1207959552"),
        ("cgroup.events", "populated 1"),
        ("cpu.stat", "usage_usec 5000"),
    ] {
        std::fs::write(path.join(name), value).unwrap();
    }
    let owner = r#"{"tenant_id":null,"metadata":{"color":"blue"}}"#;
    let mut fact = Fact {
        transition: Transition::VerifiedRunning { memory: None },
        at: std::time::Instant::now(),
        continuity: Uuid::now_v7(),
    };
    meters
        .record_with_owner(id, execution, fact, Some(owner.into()))
        .unwrap();
    fact.at += Duration::from_secs(60);
    std::fs::write(path.join("cpu.stat"), "usage_usec 35000").unwrap();
    meters
        .record_with_owner(id, execution, fact, Some(owner.into()))
        .unwrap();
    meters.ended(id);
    let item = worker.finals.try_recv().unwrap();
    assert_eq!(item.report.usage_owner_json.as_deref(), Some(owner));
    assert_eq!(item.report.running_ms, Some(60000));
    assert_eq!(item.report.cpu_usage_usec, Some(30000));
    assert_eq!(item.report.allocated_vcpu_ms, Some(120000));
    assert_eq!(item.report.allocated_memory_mib_ms, None);
}

#[test]
fn oversized_snapshot_falls_back_without_losing_the_final() {
    let (sink, mut worker) = channels("local".into(), "worker".into());
    let mut last = sample(true);
    last.usage_owner_json = Some("x".repeat(MAX_BYTES));
    sink.observe(last.clone());
    let sent = worker.finals.try_recv().unwrap();
    assert!(sent.report.usage_owner_json.is_none());
    assert_eq!(sent.report.event_id, last.event_id.to_string());
    assert_eq!(sent.report.allocated_vcpu_ms, Some(840000));
}

#[tokio::test(start_paused = true)]
async fn saturated_periodic_lane_cannot_displace_a_final_or_change_it_on_retry() {
    let (sink, worker) = channels("local".into(), "worker".into());
    for _ in 0..=PERIODIC {
        sink.observe(sample(false));
    }
    assert_eq!(worker.periodic.len(), PERIODIC);
    let last = sample(true);
    sink.observe(last.clone());
    let calls = Arc::new(Mutex::new(Vec::new()));
    let peer = Peer {
        calls: calls.clone(),
        replies: [None, Some(Err(Code::Unavailable)), Some(Ok(()))]
            .into_iter()
            .collect::<VecDeque<_>>()
            .into(),
        ..Default::default()
    };
    worker.stop.cancel();
    worker.run(peer).await;
    let (sent, periodic): (Vec<_>, Vec<_>) = calls
        .lock()
        .unwrap()
        .iter()
        .cloned()
        .partition(|report| report.is_final);
    assert_eq!((sent.len(), periodic.len()), (3, PERIODIC));
    assert_eq!(sent[0], sent[1]);
    assert_eq!(sent[1], sent[2]);
    assert_eq!(sent[0].event_id, last.event_id.to_string());
    assert_eq!(
        sent[0].counter_epoch,
        last.counters.counter_epoch.to_string()
    );
    assert_eq!(sent[0].segment_id, 2);
    assert_eq!(sent[0].observed_at.as_ref().unwrap().nanos, 123456789);
    assert_eq!(sent[0].allocated_vcpu_ms, Some(840000));
    assert_eq!(sent[0].allocated_memory_mib_ms, Some(614400000));
    assert_eq!(sent[0].running_ms, Some(300000));
    assert_eq!(sent[0].cpu_usage_usec, Some(135));
    assert_eq!(sent[0].usage_owner_json, last.usage_owner_json);
}

#[tokio::test(start_paused = true)]
async fn a_final_outlasts_a_receiver_restart_but_not_its_maximum_age() {
    for (failures, accepted) in [(8, true), (100, false)] {
        let (sink, worker) = channels("local".into(), "worker".into());
        let calls = Arc::new(Mutex::new(Vec::new()));
        let mut replies = VecDeque::from(vec![Some(Err(Code::Unavailable)); failures]);
        replies.push_back(Some(Ok(())));
        let peer = Peer {
            calls: calls.clone(),
            replies: replies.into(),
            ..Default::default()
        };
        sink.observe(sample(true));
        worker.stop.cancel();
        let before = Instant::now();
        worker.run(peer).await;
        assert_eq!(calls.lock().unwrap().len() == failures + 1, accepted);
        assert!(before.elapsed() < MAX_AGE + Duration::from_secs(2));
    }
}

#[tokio::test(start_paused = true)]
async fn a_report_that_expired_in_the_queue_is_never_sent() {
    let (sink, worker) = channels("local".into(), "worker".into());
    let calls = Arc::new(Mutex::new(Vec::new()));
    let peer = Peer {
        calls: calls.clone(),
        ..Default::default()
    };
    sink.observe(sample(true));
    tokio::time::advance(MAX_AGE).await;
    worker.stop.cancel();
    worker.run(peer).await;
    assert!(calls.lock().unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn incompatible_receiver_backs_off_then_recovers() {
    let (sink, worker) = channels("local".into(), "worker".into());
    let calls = Arc::new(Mutex::new(Vec::new()));
    let peer = Peer {
        calls: calls.clone(),
        replies: [Some(Err(Code::Unimplemented))]
            .into_iter()
            .collect::<VecDeque<_>>()
            .into(),
        ..Default::default()
    };
    sink.observe(sample(true));
    let relay = Relay {
        stop: worker.stop.clone(),
        task: tokio::spawn(worker.run(peer)),
    };
    sleep(Duration::from_millis(1)).await;
    sink.observe(sample(true));
    sleep(Duration::from_millis(1)).await;
    assert_eq!(calls.lock().unwrap().len(), 1);
    tokio::time::advance(BACKOFF).await;
    sink.observe(sample(true));
    relay.shutdown().await;
    assert_eq!(calls.lock().unwrap().len(), 2);
}

#[tokio::test(start_paused = true)]
async fn shutdown_does_not_wait_for_a_stuck_receiver() {
    let (sink, worker) = channels("local".into(), "worker".into());
    let calls = Arc::new(Mutex::new(Vec::new()));
    let peer = Peer {
        calls: calls.clone(),
        replies: Mutex::new(vec![None; FINALS].into()),
        ..Default::default()
    };
    for _ in 0..FINALS {
        sink.observe(sample(true));
    }
    let relay = Relay {
        stop: worker.stop.clone(),
        task: tokio::spawn(worker.run(peer)),
    };
    let before = Instant::now();
    relay.shutdown().await;
    assert!(before.elapsed() <= DRAIN);
    assert!(calls.lock().unwrap().len() <= 2 * CALLS);
    assert!(sink.finals.is_closed());
}

#[tokio::test(start_paused = true)]
async fn a_full_node_drains_every_final_at_shutdown() {
    let (sink, worker) = channels("local".into(), "worker".into());
    let calls = Arc::new(Mutex::new(Vec::new()));
    let peer = Peer {
        calls: calls.clone(),
        latency: Duration::from_millis(20),
        ..Default::default()
    };
    for _ in 0..FINALS {
        sink.observe(sample(true));
    }
    let relay = Relay {
        stop: worker.stop.clone(),
        task: tokio::spawn(worker.run(peer)),
    };
    let before = Instant::now();
    relay.shutdown().await;
    // Finished, not aborted at the limit.
    assert!(before.elapsed() < DRAIN);
    assert_eq!(calls.lock().unwrap().len(), FINALS);
}

#[tokio::test(start_paused = true)]
async fn calls_wait_out_a_shared_pause_before_dialing() {
    let client = Client::default();
    client.0.lock().await.pause();
    let before = Instant::now();
    // No endpoint is configured, so the dial after the pause fails.
    assert_eq!(client.send(Report::default()).await, Err(Code::Unavailable));
    assert!(before.elapsed() >= UNREACHABLE);
    assert!(client.0.lock().await.paused_until.unwrap() > Instant::now());
}
