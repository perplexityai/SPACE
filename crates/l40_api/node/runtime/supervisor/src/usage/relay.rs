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
use tokio::time::{Instant, sleep, sleep_until, timeout, timeout_at};
use tokio_util::sync::CancellationToken;
use tonic::Code;

use super::UsageMeters;
use super::observation::{Observation, ObservationSink};

#[cfg(test)]
mod tests;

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
// All calls share this pause, so an outage does not make each of them dial.
const UNREACHABLE: Duration = Duration::from_secs(1);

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

/// One shared connection.
#[derive(Default)]
struct Client(Mutex<Connection>);

#[derive(Default)]
struct Connection {
    /// Identifies the client, so a late timeout cannot discard its replacement.
    dialed: u64,
    client: Option<AuthenticatedClusterApiClient>,
    paused_until: Option<Instant>,
}

impl Connection {
    fn pause(&mut self) {
        self.paused_until = Some(Instant::now() + UNREACHABLE);
    }
}

impl Transport for Client {
    async fn send(&self, report: Report) -> Result<(), Code> {
        let (dialed, mut client) = loop {
            let mut slot = self.0.lock().await;
            // Waited out here, so a pause never uses up a report's attempts.
            if let Some(until) = slot.paused_until.filter(|until| Instant::now() < *until) {
                drop(slot);
                sleep_until(until).await;
                continue;
            }
            if let Some(client) = &slot.client {
                break (slot.dialed, client.clone());
            }
            // Separate from the call budget, or a slow connect never completes.
            let Ok(Ok(client)) = timeout(CONNECT, connect_from_env()).await else {
                slot.pause();
                return Err(Code::Unavailable);
            };
            slot.dialed += 1;
            slot.client = Some(client.clone());
            break (slot.dialed, client);
        };
        match timeout(CALL, client.report_sandbox_usage(report)).await {
            Ok(Ok(_)) => Ok(()),
            // The channel reconnects itself. Rebuilding it on an error reply
            // would add load to a control plane that is already refusing work.
            Ok(Err(status)) => {
                if status.code() == Code::Unavailable {
                    self.0.lock().await.pause();
                }
                Err(status.code())
            }
            // No reply can mean a dead connection, so dial again.
            Err(_) => {
                let mut slot = self.0.lock().await;
                if slot.dialed == dialed {
                    slot.client = None;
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
            // timeout_at polls once even when late, which would start a call.
            if Instant::now() >= expires {
                return Some("expired");
            }
            match client.send(item.report.clone()).await {
                Ok(()) => return None,
                Err(Code::Unimplemented) => return Some("incompatible"),
                Err(Code::InvalidArgument | Code::PermissionDenied | Code::Unauthenticated) => {
                    return Some("rejected");
                }
                Err(_) if attempt == 2 && !item.report.is_final => return Some("exhausted"),
                Err(_) => {
                    // Random, so workers refused together do not return together.
                    let base = rand::random_range(50..=100);
                    sleep(Duration::from_millis(base << attempt.min(4))).await;
                }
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
