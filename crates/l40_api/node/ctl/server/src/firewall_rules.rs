//! Firewall rule delivery: node-ctl fetches its worker's current instructions
//! once at start and again on each typed `FirewallRulesChanged` wake, sends
//! them unchanged to node-manager, and reports node-manager's answer to a
//! pending round. A wake means "fetch again", never "install this revision",
//! and stays pending until a Fetch, the Sync it leads to and any Report are
//! answered: a pass with any of them unanswered is fetched again after a
//! capped backoff, so a retry delivers current instructions.
//! Within a pass a Report is only ever resent unchanged, after an error that
//! may hide a stored report or a transient one; one that still fails leaves
//! its pass unfinished too, and the pass fetched again reports whatever
//! node-manager answers then. node-manager's replay protection and the control
//! plane's acceptance decide the rest. A worker delivers only with
//! [`ENABLED_ENV`] on.

use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use pplx_space_common_grpc::{GrpcRetryContext, GrpcRetryPolicy};
use pplx_space_env_vars::Environment;
use pplx_space_node_api_client::proto::{
    FetchFirewallRulesRequest, FetchFirewallRulesResponse, FirewallRulesAssignment,
    FirewallRulesPendingRound, FirewallRulesReportOutcome, NodeRole, ReportFirewallRulesRequest,
    ReportFirewallRulesResponse,
};
use pplx_space_node_mgr_client::NodeManagerGrpcClient;
use pplx_space_node_mgr_client::proto as node_manager;
use tokio::sync::Notify;
use tokio::task::JoinError;
use tokio::time::Instant;
use tokio_util::task::AbortOnDropHandle;
use tonic::{Code, Request, Response, Status};

/// Turns delivery on for a worker when truthy. Off by default; an
/// unrecognized value reads as off.
const ENABLED_ENV: &str = "SPACE_NODECTL_FIREWALL_RULES_ENABLED";
/// Names one worker, by node ID or Kubernetes node name, that applies its
/// rules but never reports them, so a Kind scenario can show that unreported
/// rules never complete. Read only with `test-hooks`.
const WITHHOLD_REPORT_HOOK: &str = "SPACE_NODECTL_TEST_FIREWALL_RULES_WITHHOLD_REPORT";
/// `pplx_space_sandbox_pod`'s name for it, which node-ctl links only with
/// `kubernetes`.
const K8S_NODE_NAME_ENV: &str = "SPACE_K8S_NODE_NAME";

const FETCH_BUDGET: Duration = Duration::from_secs(10);
/// After a pass whose Fetch or Sync wasn't answered, or whose Report failed,
/// the wait before the next: this, doubling up to [`FETCH_RETRY_MAX`]. A wake
/// ends a wait early.
const FETCH_RETRY_FIRST: Duration = Duration::from_secs(1);
const FETCH_RETRY_MAX: Duration = Duration::from_secs(60);
const SYNC_BUDGET: Duration = Duration::from_secs(10);
/// A Sync that asks a question waits up to this: under node-manager's 120 s
/// limit per call, and over one sweep plus a slot's dispatch wait.
const OBSERVE_BUDGET: Duration = Duration::from_secs(100);
const REPORT_BUDGET: Duration = Duration::from_secs(10);
/// An outer bound only has to catch a hung connect, so it trails the request
/// deadline enough for the deadline's answer to arrive first.
const CONNECT_MARGIN: Duration = Duration::from_secs(2);
/// The control plane's window for a report, from its round's first issue
/// (the firewall rules store's `REPORT_MAX_AGE`). It only bounds how long
/// node-ctl tries.
const REPORT_WINDOW: Duration = Duration::from_secs(300);
/// At most two resends of a Report, within the round's window.
const REPORT_RETRY: GrpcRetryPolicy = GrpcRetryPolicy {
    max_retries: 2,
    initial_delay: Duration::from_secs(1),
    backoff_multiplier: 2.0,
    max_delay: Duration::from_secs(2),
    // Only so the helper's default doesn't cut it short: the round's deadline,
    // as the retry context, is the real limit.
    max_elapsed: REPORT_WINDOW,
    jitter_factor: 0.2,
    max_server_retry_after: Duration::from_secs(2),
};
/// What a round's window keeps after the observation: each Report attempt,
/// and twice the longest backoff before it, which covers its jitter.
const REPORT_RESERVE: Duration = REPORT_BUDGET
    .saturating_add(CONNECT_MARGIN)
    .saturating_add(REPORT_RETRY.max_delay.saturating_mul(2))
    .saturating_mul(REPORT_RETRY.max_retries as u32 + 1);

/// Wakes the delivery task. At most one wake waits, so a wake during a
/// delivery causes exactly one more fetch.
#[derive(Clone)]
pub(crate) struct Wake(Arc<Notify>);

impl Wake {
    pub(crate) fn wake(&self) {
        self.0.notify_one();
    }
}

pub(crate) trait Hops: Send + Sync + 'static {
    fn fetch(&self) -> impl Future<Output = Result<FetchFirewallRulesResponse, Status>> + Send;

    /// `budget` bounds the call on node-manager's side.
    fn sync(
        &self,
        request: node_manager::SyncFirewallRulesRequest,
        budget: Duration,
    ) -> impl Future<Output = Result<node_manager::SyncFirewallRulesResponse, Status>> + Send;

    fn report(
        &self,
        request: ReportFirewallRulesRequest,
    ) -> impl Future<Output = Result<ReportFirewallRulesResponse, Status>> + Send;
}

/// Fetch from and report to the cluster API with node-ctl's bearer, and sync
/// with `manager`.
pub(crate) struct ClusterAndManager {
    pub(crate) manager: NodeManagerGrpcClient,
}

impl Hops for ClusterAndManager {
    async fn fetch(&self) -> Result<FetchFirewallRulesResponse, Status> {
        let mut cluster = crate::connect_cluster_api()
            .await
            .map_err(|error| Status::unavailable(error.to_string()))?;
        let mut request = Request::new(FetchFirewallRulesRequest {});
        request.set_timeout(FETCH_BUDGET);
        cluster
            .fetch_firewall_rules(request)
            .await
            .map(Response::into_inner)
    }

    async fn sync(
        &self,
        request: node_manager::SyncFirewallRulesRequest,
        budget: Duration,
    ) -> Result<node_manager::SyncFirewallRulesResponse, Status> {
        let mut request = crate::local_manager_request(request, false);
        // Bounds the call on node-manager's side too; the caller's timeout
        // also bounds connecting.
        request.set_timeout(budget);
        self.manager
            .clone()
            .sync_firewall_rules(request)
            .await
            .map(Response::into_inner)
    }

    async fn report(
        &self,
        request: ReportFirewallRulesRequest,
    ) -> Result<ReportFirewallRulesResponse, Status> {
        let mut cluster = crate::connect_cluster_api()
            .await
            .map_err(|error| Status::unavailable(error.to_string()))?;
        let mut request = Request::new(request);
        request.set_timeout(REPORT_BUDGET);
        cluster
            .report_firewall_rules(request)
            .await
            .map(Response::into_inner)
    }
}

/// Delivery as node-ctl runs it: off, or its task and the task's wake.
pub(crate) struct Delivery(Option<(Wake, AbortOnDropHandle<()>)>);

impl Delivery {
    /// Started only on a worker with [`ENABLED_ENV`] on, which is read once here.
    pub(crate) fn start(
        env: &dyn Environment,
        role: Option<NodeRole>,
        node_id: &str,
        manager: NodeManagerGrpcClient,
    ) -> Self {
        let (raw, delivers) = delivers(env, role);
        tracing::info!(
            setting = ENABLED_ENV,
            raw = raw.as_deref().unwrap_or("<unset>"),
            node_role = crate::node_role_label(role),
            delivers,
            "firewall rules delivery"
        );
        Self(delivers.then(|| {
            spawn(
                ClusterAndManager { manager },
                Report::from_env(env, node_id),
            )
        }))
    }

    pub(crate) fn wake(&self) -> Option<Wake> {
        self.0.as_ref().map(|(wake, _)| wake.clone())
    }

    /// Resolves once the task has ended, which only a panic ends; never while
    /// delivery is off.
    pub(crate) async fn ended(&mut self) -> Result<(), JoinError> {
        match &mut self.0 {
            Some((_, task)) => task.await,
            None => std::future::pending().await,
        }
    }

    /// Stops the task and waits until it has, so no hop starts after this.
    pub(crate) async fn stop(self) {
        if let Some((_, task)) = self.0 {
            task.abort();
            let _stopped = task.await;
        }
    }
}

/// The setting's raw value, and whether a node-ctl with `role` delivers: only
/// a worker's does, and an unset role is a worker's, as everywhere else.
fn delivers(env: &dyn Environment, role: Option<NodeRole>) -> (Option<String>, bool) {
    let raw = env.var(ENABLED_ENV).ok();
    let worker = matches!(role, None | Some(NodeRole::Worker));
    let delivers = worker && pplx_space_env_vars::env_flag(raw.as_deref(), false);
    (raw, delivers)
}

/// Whether a pass reports node-manager's answer.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Report {
    Send,
    /// Only a test hook withholds it.
    Withhold,
}

impl Report {
    fn from_env(env: &dyn Environment, node_id: &str) -> Self {
        let Some(named) = pplx_space_test_hooks::test_hook(env, WITHHOLD_REPORT_HOOK) else {
            return Self::Send;
        };
        let named = named.trim();
        let node_name = env.var(K8S_NODE_NAME_ENV).ok();
        let names_this = named == node_id || node_name.as_deref().map(str::trim) == Some(named);
        // An empty hook names no worker, even one with an empty node name.
        if !named.is_empty() && names_this {
            Self::Withhold
        } else {
            Self::Send
        }
    }
}

/// Start the delivery task, which fetches once at start and stops when its
/// handle drops; deliveries never overlap.
pub(crate) fn spawn(hops: impl Hops, reporting: Report) -> (Wake, AbortOnDropHandle<()>) {
    let notify = Arc::new(Notify::new());
    let wake = Wake(notify.clone());
    // The startup pass, so work already pending needs no wake.
    wake.wake();
    let delivery = tokio::spawn(async move {
        loop {
            notify.notified().await;
            // A wake stays pending until a pass's hops are answered.
            let mut retry_in = FETCH_RETRY_FIRST;
            let mut repeat = false;
            while let Err(Unanswered(hop, error)) = deliver(&hops, reporting).await {
                // A peer that keeps refusing is retried at the cap; once is
                // enough to say so.
                if repeat {
                    tracing::debug!(hop, %error, "firewall rules hop unanswered again");
                } else {
                    tracing::warn!(hop, %error, "firewall rules hop unanswered; retrying");
                }
                repeat = true;
                tokio::select! {
                    () = tokio::time::sleep(retry_in) => {}
                    () = notify.notified() => {}
                }
                retry_in = retry_in.saturating_mul(2).min(FETCH_RETRY_MAX);
            }
        }
    });
    (wake, AbortOnDropHandle::new(delivery))
}

/// The pending round a pass asks about, and when its answer stops counting.
struct Question {
    round: u64,
    generation: u64,
    deadline: Instant,
}

impl Question {
    /// None for a round an older server sent without its generation or its
    /// issue time: neither is inferred.
    fn of(pending: FirewallRulesPendingRound) -> Option<Self> {
        let generation = pending.assignment_generation?;
        let issued_at = SystemTime::try_from(pending.issued_at?).ok()?;
        // A clock behind the control plane's reads no age.
        let age = SystemTime::now()
            .duration_since(issued_at)
            .unwrap_or_default();
        Some(Self {
            round: pending.round,
            generation,
            deadline: Instant::now() + REPORT_WINDOW.saturating_sub(age),
        })
    }

    /// How long the Sync may wait for the answer and still leave its Report time.
    fn observe_budget(&self) -> Duration {
        let observed_by = self.deadline.checked_sub(REPORT_RESERVE);
        let left = observed_by.map_or(Duration::ZERO, |by| {
            by.saturating_duration_since(Instant::now())
        });
        left.min(OBSERVE_BUDGET)
    }

    fn local(&self) -> node_manager::FirewallRulesQuestion {
        node_manager::FirewallRulesQuestion {
            round: Some(self.round),
            assignment_generation: Some(self.generation),
        }
    }

    /// The Report of `observation`, moved as is, if it answers this question
    /// for `node_id`.
    fn report(
        &self,
        node_id: &str,
        observation: node_manager::FirewallRulesObservation,
    ) -> Option<ReportFirewallRulesRequest> {
        let node_manager::FirewallRulesObservation {
            node_id: observed,
            round,
            assignment_generation,
            revision_id,
            manager_epoch,
            census,
            census_gaps,
            slots,
            extra_namespaces,
            install_refused,
        } = observation;
        let answers = observed == node_id
            && round == Some(self.round)
            && assignment_generation == Some(self.generation);
        answers.then_some(ReportFirewallRulesRequest {
            node_id: observed,
            round,
            assignment_generation,
            revision_id,
            manager_epoch,
            census,
            census_gaps,
            slots,
            extra_namespaces,
            install_refused,
        })
    }
}

/// The hop a pass ended at without a reply, and why.
struct Unanswered(&'static str, Status);

/// One pass, unfinished unless its Fetch, any Sync and any Report were
/// answered.
async fn deliver(hops: &impl Hops, reporting: Report) -> Result<(), Unanswered> {
    let FetchFirewallRulesResponse {
        node_id,
        assignment,
        pending_round,
    } = match tokio::time::timeout(FETCH_BUDGET + CONNECT_MARGIN, hops.fetch()).await {
        Ok(Ok(response)) => response,
        Ok(Err(error)) => return Err(Unanswered("fetch", error)),
        Err(_elapsed) => {
            let error = Status::deadline_exceeded("firewall rules fetch timed out");
            return Err(Unanswered("fetch", error));
        }
    };
    sync_and_report(hops, reporting, node_id, assignment, pending_round).await
}

/// Sync what a Fetch answered and report node-manager's answer to its round.
/// Every refusal is retried: node-manager can come to accept without a wake,
/// by a restart with its binding on, an upgrade or a deleted record. A
/// ruleset node-manager tried and refused is an answer, not a refusal: the
/// control plane's next round delivers it again.
async fn sync_and_report(
    hops: &impl Hops,
    reporting: Report,
    node_id: String,
    assignment: Option<FirewallRulesAssignment>,
    pending_round: Option<FirewallRulesPendingRound>,
) -> Result<(), Unanswered> {
    // Asked only while the round leaves its answer at least an assignment's
    // budget, read once so the Sync gets the budget that admitted it.
    let question = pending_round.and_then(Question::of).and_then(|question| {
        let budget = question.observe_budget();
        (budget >= SYNC_BUDGET).then_some((question, budget))
    });
    // No assignment leaves local state alone; one to an empty revision doesn't.
    if assignment.is_none() && question.is_none() {
        return Ok(());
    }
    let budget = question.as_ref().map_or(SYNC_BUDGET, |&(_, budget)| budget);
    let request = node_manager::SyncFirewallRulesRequest {
        node_id: node_id.clone(),
        assignment: assignment.map(
            |FirewallRulesAssignment {
                 generation,
                 revision_id,
                 revision,
             }| node_manager::FirewallRulesAssignment {
                generation,
                revision_id,
                revision,
            },
        ),
        question: question.as_ref().map(|(question, _)| question.local()),
    };
    // A lost reply proves neither outcome, so this claims neither. Resending
    // is safe: node-manager replays an accepted assignment and a round's
    // observation.
    let reply =
        match tokio::time::timeout(budget + CONNECT_MARGIN, hops.sync(request, budget)).await {
            Ok(Ok(reply)) => reply,
            Ok(Err(error)) => return Err(Unanswered("sync", error)),
            Err(_elapsed) => {
                let error = Status::deadline_exceeded("node-manager didn't answer in time");
                return Err(Unanswered("sync", error));
            }
        };
    tracing::debug!(?reply.acceptance, ?reply.dispatch, "node-manager answered firewall sync");
    // From here node-manager has answered; only a failed Report leaves the
    // pass unfinished, and fetching again asks the round again while it leaves
    // time to report.
    let Some((question, _)) = question else {
        return Ok(());
    };
    let Some(observation) = reply.observation else {
        tracing::info!(
            question.round,
            unanswered = reply.unanswered,
            "firewall round unanswered"
        );
        return Ok(());
    };
    if reporting == Report::Withhold {
        tracing::warn!(
            question.round,
            "firewall rules report withheld by a test hook"
        );
        return Ok(());
    }
    let Some(report) = question.report(&node_id, observation) else {
        tracing::warn!(
            question.round,
            "node-manager answered another firewall question"
        );
        return Ok(());
    };
    send(hops, report, question.deadline)
        .await
        .map_err(|error| {
            let message = format!("round {}: {}", question.round, error.message());
            Unanswered("report", Status::new(error.code(), message))
        })
}

/// Sends `report` until the control plane answers it, resending it unchanged
/// after an error that may hide a stored report or a transient one, at most
/// until `deadline`. Any answer is final for this report; an error is not.
async fn send(
    hops: &impl Hops,
    report: ReportFirewallRulesRequest,
    deadline: Instant,
) -> Result<(), Status> {
    let round = report.round;
    let context =
        GrpcRetryContext::with_timeout(deadline.saturating_duration_since(Instant::now()));
    let sent = pplx_space_common_grpc::retry_grpc_status_with_context_if(
        "cluster-api",
        "ReportFirewallRules",
        REPORT_RETRY,
        context,
        // Errors a stored report can also come back as. The helper also resends
        // after UNAVAILABLE, UNKNOWN, a transport error, or RESOURCE_EXHAUSTED
        // with a short retry hint. Safe for the same bytes: once one is
        // stored, a repeat changes nothing and is answered DUPLICATE.
        |status| {
            matches!(
                status.code(),
                Code::Internal | Code::DeadlineExceeded | Code::Cancelled
            )
        },
        || {
            let attempt = hops.report(report.clone());
            async move {
                tokio::time::timeout(REPORT_BUDGET + CONNECT_MARGIN, attempt)
                    .await
                    .unwrap_or_else(|_elapsed| {
                        Err(Status::deadline_exceeded("firewall rules report timed out"))
                    })
            }
        },
    )
    .await;
    match sent?.outcome() {
        FirewallRulesReportOutcome::Accepted | FirewallRulesReportOutcome::Duplicate => {
            tracing::debug!(?round, "firewall rules report stored");
        }
        // Final for this answer; the next wake, not a retry, fetches again.
        outcome => tracing::warn!(?round, ?outcome, "firewall rules report not accepted"),
    }
    Ok(())
}

/// Serve node-ctl's gRPC service on `listener` with firewall delivery on,
/// fetching from and reporting to `cluster_endpoint` with the bearer
/// production reads, and syncing with the node-manager on `node_mgr_socket`.
/// The reconcile worker doesn't run. Call once per process.
#[cfg(any(test, feature = "test-support"))]
pub async fn serve_firewall_wake_for_test(
    listener: tokio::net::UnixListener,
    cluster_endpoint: String,
    node_mgr_socket: &std::path::Path,
    shutdown: tokio_util::sync::CancellationToken,
) -> Result<(), tonic::transport::Error> {
    crate::CLUSTER_NODE_API_ENDPOINT
        .set(Some(cluster_endpoint))
        .expect("cluster endpoint configured once per process");
    // Nothing drains the reconcile queue, so drains are dropped.
    let (tx, _) = tokio::sync::mpsc::channel(1);
    let (wake, delivery) = spawn(
        ClusterAndManager {
            manager: pplx_space_node_mgr_client::lazy_at(node_mgr_socket),
        },
        Report::Send,
    );
    let service = crate::NodeCtlService::new(
        tx.clone(),
        crate::ClusterReconcileTrigger::new(tx, ""),
        pplx_space_node_ctl_store::database::SharedConnection::new(
            pplx_space_node_ctl_store::database::Connection::open_in_memory(),
        ),
        Some(wake),
    );
    let served = pplx_space_grpc_server::grpc_server_builder()
        .add_service(
            pplx_space_node_api_client::proto::node_ctl_server::NodeCtlServer::new(service),
        )
        .serve_with_incoming_shutdown(
            tokio_stream::wrappers::UnixListenerStream::new(listener),
            shutdown.cancelled_owned(),
        )
        .await;
    // Stopping delivery wherever it is means no Sync or Report starts after this returns.
    delivery.abort();
    let _stopped = delivery.await;
    served
}

#[cfg(test)]
mod tests;
