//! The meter only tries a bounded channel. Connection setup, network I/O and
//! retry delays run on the consumer, after the meter lock has been released.
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt as _;
use futures_util::stream::FuturesUnordered;
use pplx_space_metrics_emit::{counter, gauge, tag, timing_ms};
use pplx_space_node_api_client::cluster::{AuthenticatedClusterApiClient, connect_from_env};
use pplx_space_node_api_client::proto::ReportSandboxUsageRequest as Report;
use pplx_space_node_runtime_core::cgroup_paths::CGROUP_BASE;
use prost::Message;
use tokio::sync::{Mutex, mpsc};
use tokio::time::{Instant, sleep, timeout, timeout_at};
use tokio_util::sync::CancellationToken;
use tonic::Code;

use super::UsageMeters;
use super::observation::{Observation, ObservationSink};

const PERIODIC: usize = 128;
// A stopping supervisor closes every VM on the node at once.
const FINALS: usize = 512;
const CALLS: usize = 8;
// Leaves most calls to finals, so a slow periodic report never delays them.
const PERIODIC_CALLS: usize = 2;
const MAX_BYTES: usize = 64 * 1024;
const MAX_AGE: Duration = Duration::from_secs(15);
const CONNECT: Duration = Duration::from_secs(5);
// Outlasts the receiver deadline, so a refusal arrives and keeps the connection.
const CALL: Duration = Duration::from_millis(1500);
const DRAIN: Duration = Duration::from_secs(2);
const BACKOFF: Duration = Duration::from_secs(30);

fn dropped(reason: &'static str, is_final: bool) {
    counter(
        "usage.relay.dropped",
        1,
        &[tag("reason", reason), tag("final", is_final)],
    );
}

fn backlog(count: usize) {
    gauge("usage.relay.backlog", count as f64, &[]);
}

struct Pending {
    report: Report,
    since: Instant,
    outcome: Option<&'static str>,
}

// Includes items left in the channels or in a cancelled RPC at shutdown.
impl Drop for Pending {
    fn drop(&mut self) {
        if let Some(reason) = self.outcome {
            dropped(reason, self.report.is_final);
        }
    }
}

struct Sink {
    cluster: String,
    node: String,
    finals: mpsc::Sender<Pending>,
    periodic: mpsc::Sender<Pending>,
}

impl ObservationSink for Sink {
    fn observe(&self, observation: Observation) {
        let tx = if observation.is_final {
            &self.finals
        } else {
            &self.periodic
        };
        let Ok(slot) = tx.try_reserve() else {
            dropped("full", observation.is_final);
            return;
        };
        let c = observation.counters;
        let mut report = Report {
            cluster_id: self.cluster.clone(),
            node_id: self.node.clone(),
            sandbox_id: observation.sandbox.to_string(),
            usage_owner_json: observation.usage_owner_json,
            event_id: observation.event_id.to_string(),
            counter_epoch: c.counter_epoch.to_string(),
            segment_id: c.segment_id,
            observed_at: Some(prost_types::Timestamp {
                seconds: observation.observed_at.as_second(),
                nanos: observation.observed_at.subsec_nanosecond(),
            }),
            is_final: observation.is_final,
            cpu_usage_usec: c.cpu_usage_usec,
            allocated_vcpu_ms: c.allocated_vcpu_ms,
            allocated_memory_mib_ms: c.allocated_memory_mib_ms,
            running_ms: Some(c.running_ms),
        };
        // JSON escaping can push a legal snapshot over the wire budget. Keep
        // the entire observation and use the receiver's legacy lookup.
        if report.encoded_len() > MAX_BYTES && report.usage_owner_json.take().is_some() {
            counter("usage.relay.oversize_owner", 1, &[]);
        }
        if report.encoded_len() > MAX_BYTES {
            dropped("oversize", report.is_final);
            return;
        }
        backlog(FINALS + PERIODIC - self.finals.capacity() - self.periodic.capacity());
        slot.send(Pending {
            report,
            since: Instant::now(),
            outcome: Some("shutdown"),
        });
    }
}

trait Transport: Send + Sync {
    fn send(&self, report: Report) -> impl Future<Output = Result<(), Code>> + Send;
}

/// One shared connection. The number identifies it, so a late timeout cannot
/// discard its replacement.
#[derive(Default)]
struct Client(Mutex<(u64, Option<AuthenticatedClusterApiClient>)>);

impl Transport for Client {
    async fn send(&self, report: Report) -> Result<(), Code> {
        let (dialed, mut client) = {
            let mut slot = self.0.lock().await;
            if let Some(client) = &slot.1 {
                (slot.0, client.clone())
            } else {
                // Separate from the call budget, or a slow connect never completes.
                let client = timeout(CONNECT, connect_from_env())
                    .await
                    .map_err(|_| Code::DeadlineExceeded)?
                    .map_err(|_| Code::Unavailable)?;
                *slot = (slot.0 + 1, Some(client.clone()));
                (slot.0, client)
            }
        };
        match timeout(CALL, client.report_sandbox_usage(report)).await {
            Ok(Ok(_)) => Ok(()),
            // The channel reconnects itself. Rebuilding it on an error reply
            // would add load to a control plane that is already refusing work.
            Ok(Err(status)) => Err(status.code()),
            // No reply can mean a dead connection, so dial again.
            Err(_) => {
                let mut slot = self.0.lock().await;
                if slot.0 == dialed {
                    slot.1 = None;
                }
                Err(Code::DeadlineExceeded)
            }
        }
    }
}

struct Worker {
    finals: mpsc::Receiver<Pending>,
    periodic: mpsc::Receiver<Pending>,
    stop: CancellationToken,
}

fn channels(cluster: String, node: String) -> (Sink, Worker) {
    let (finals, f) = mpsc::channel(FINALS);
    let (periodic, p) = mpsc::channel(PERIODIC);
    (
        Sink {
            cluster,
            node,
            finals,
            periodic,
        },
        Worker {
            finals: f,
            periodic: p,
            stop: CancellationToken::new(),
        },
    )
}

/// Send one observation, unchanged on every attempt. True when the receiver
/// cannot accept usage at all.
async fn deliver(client: &impl Transport, mut item: Pending) -> bool {
    let expires = item.since + MAX_AGE;
    item.outcome = Some("shutdown");
    let attempts = async {
        // Finals have no successor, so they retry until they expire.
        for attempt in 0_u32.. {
            match client.send(item.report.clone()).await {
                Ok(()) => return None,
                Err(Code::Unimplemented | Code::FailedPrecondition) => return Some("incompatible"),
                Err(Code::InvalidArgument | Code::PermissionDenied | Code::Unauthenticated) => {
                    return Some("rejected");
                }
                Err(_) if attempt == 2 && !item.report.is_final => return Some("exhausted"),
                Err(_) => sleep(Duration::from_millis(100 << attempt.min(4))).await,
            }
        }
        None
    };
    let outcome = timeout_at(expires, attempts)
        .await
        .unwrap_or(Some("expired"));
    item.outcome = outcome;
    if outcome.is_none() {
        timing_ms(
            "usage.relay.acceptance_ms",
            item.since.elapsed().as_secs_f64() * 1000.0,
            &[],
        );
    }
    outcome == Some("incompatible")
}

impl Worker {
    async fn run(mut self, client: impl Transport) {
        let client = &client;
        let mut calls = FuturesUnordered::new();
        let mut periodic_calls = 0;
        let mut draining = false;
        let mut blocked_until = Instant::now();
        loop {
            let mut item = tokio::select! {
                biased;
                () = self.stop.cancelled(), if !draining => {
                    draining = true;
                    self.finals.close();
                    self.periodic.close();
                    continue;
                }
                Some((periodic, incompatible)) = calls.next() => {
                    if periodic {
                        periodic_calls -= 1;
                    }
                    if incompatible {
                        blocked_until = Instant::now() + BACKOFF;
                    }
                    continue;
                }
                Some(item) = self.finals.recv(), if calls.len() < CALLS => item,
                Some(item) = self.periodic.recv(),
                    if periodic_calls < PERIODIC_CALLS && calls.len() < CALLS => item,
                else => break,
            };
            backlog(self.finals.len() + self.periodic.len());
            if Instant::now() < blocked_until {
                item.outcome = Some("incompatible");
                continue;
            }
            let periodic = !item.report.is_final;
            if periodic {
                periodic_calls += 1;
            }
            calls.push(async move { (periodic, deliver(client, item).await) });
        }
    }
}

pub(crate) struct Relay {
    stop: CancellationToken,
    task: tokio::task::JoinHandle<()>,
}

impl Relay {
    pub(crate) async fn shutdown(mut self) {
        self.stop.cancel();
        if timeout(DRAIN, &mut self.task).await.is_err() {
            self.task.abort();
            let _ = self.task.await;
        }
        backlog(0);
    }
}

/// No relay, credentials or connection until the operator opts in. Reuse
/// the registered node identity; never create a new node ID for accounting.
pub(crate) fn start(meters: &mut UsageMeters) -> Option<Relay> {
    let cluster = std::env::var("SPACE_USAGE_RELAY_CLUSTER_ID").ok()?;
    if cluster.trim().is_empty() {
        return None;
    }
    let node = std::env::var("SPACE_NODE_ID")
        .ok()
        .filter(|id| !id.trim().is_empty())
        .or_else(|| std::fs::read_to_string("/space/etc/node-id").ok());
    let Some(node) = node.filter(|id| !id.trim().is_empty()) else {
        tracing::warn!("usage relay disabled: no registered node identity");
        return None;
    };
    let (sink, worker) = channels(cluster, node.trim().to_owned());
    *meters = UsageMeters::at(CGROUP_BASE.into(), Arc::new(sink));
    Some(Relay {
        stop: worker.stop.clone(),
        task: tokio::spawn(worker.run(Client::default())),
    })
}

#[cfg(test)]
mod tests {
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
        meters.record(id, execution, fact).unwrap();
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
        relay.shutdown().await;
        assert_eq!(calls.lock().unwrap().len(), FINALS);
    }
}
