//! Firewall rule delivery: node-ctl fetches its worker's current instructions
//! at start, on each typed `FirewallRulesChanged` wake and on a timer, sends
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
use rand::RngExt as _;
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

/// Seconds between refetches without a wake; `0` turns them off.
const REFETCH_ENV: &str = "SPACE_NODECTL_FIREWALL_RULES_REFETCH_SECS";
const REFETCH_DEFAULT: Duration = Duration::from_secs(300);
/// A shorter period would fetch more often than a refused pass retries.
const REFETCH_FLOOR: Duration = FETCH_RETRY_MAX;
const REFETCH_CEILING: Duration = Duration::from_secs(24 * 60 * 60);
/// After a ruleset node-manager refused, a refetch syncs it again only after
/// this, doubling for the same assignment up to [`REFUSED_RETRY_MAX`], each
/// wait jittered by a fifth either way so refused workers stay spread out:
/// each retry reruns node-manager's trial install.
const REFUSED_RETRY_FIRST: Duration = Duration::from_secs(300);
const REFUSED_RETRY_MAX: Duration = Duration::from_secs(60 * 60);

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
    /// Started only on a worker with [`ENABLED_ENV`] on, which is read once
    /// here, as is [`REFETCH_ENV`].
    pub(crate) fn start(
        env: &dyn Environment,
        role: Option<NodeRole>,
        node_id: &str,
        manager: NodeManagerGrpcClient,
    ) -> Self {
        let (raw, delivers) = delivers(env, role);
        let (refetch_raw, refetch) = Refetch::from_env(env);
        tracing::info!(
            setting = ENABLED_ENV,
            raw = raw.as_deref().unwrap_or("<unset>"),
            node_role = crate::node_role_label(role),
            delivers,
            refetch_setting = REFETCH_ENV,
            refetch_raw = refetch_raw.as_deref().unwrap_or("<unset>"),
            refetch_secs = refetch.secs(),
            "firewall rules delivery"
        );
        Self(delivers.then(|| {
            spawn(
                ClusterAndManager { manager },
                Report::from_env(env, node_id),
                refetch,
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

/// What starts a pass, and so whether it syncs what node-manager already
/// answered.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Cause {
    /// The startup pass or a wake: syncs whatever it fetched.
    Wake,
    /// [`Refetch`]: syncs only what node-manager hasn't answered for, or a
    /// refusal due again.
    Timer,
}

/// A pass node-ctl starts itself when no wake came: the backstop for a wake
/// that never arrives, such as one for a worker that wasn't registered, an
/// abort that skipped it, or one that ran out of delivery attempts, and for a
/// ruleset node-manager refused, which no round redelivers to a worker that
/// isn't a rollout target. A refetch fetches like a wake, but syncs an
/// assignment only once it differs from what node-manager last accepted or
/// refused, or a refusal's backoff is due, since node-manager restarts its
/// node-wide pass, which launches wait for, on every delivery. A pending
/// round's question about the accepted generation is still asked, alone; one
/// about another isn't.
///
/// Not covered: node-manager losing an accepted record while node-ctl keeps
/// running. A refetch trusts node-ctl's memory of the acceptance, so only a
/// wake or a node-ctl restart delivers it again.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Refetch {
    Off,
    /// Each wait is this, jittered by a quarter either way, from the end of
    /// the last pass.
    Every(Duration),
}

impl Refetch {
    /// The setting's raw value and what it reads as: unset or blank is the
    /// default, and a value outside the floor and ceiling is moved to the
    /// nearer one.
    fn from_env(env: &dyn Environment) -> (Option<String>, Self) {
        let raw = env.var(REFETCH_ENV).ok();
        let refetch = Self::parse(raw.as_deref());
        (raw, refetch)
    }

    fn parse(raw: Option<&str>) -> Self {
        let raw = raw.map(str::trim).unwrap_or_default();
        if raw.is_empty() {
            return Self::Every(REFETCH_DEFAULT);
        }
        match raw.parse::<u64>() {
            Ok(0) => Self::Off,
            Ok(secs) => {
                Self::Every(Duration::from_secs(secs).clamp(REFETCH_FLOOR, REFETCH_CEILING))
            }
            Err(_) => {
                tracing::warn!(
                    setting = REFETCH_ENV,
                    raw,
                    default_secs = REFETCH_DEFAULT.as_secs(),
                    "unreadable firewall rules refetch period; using the default"
                );
                Self::Every(REFETCH_DEFAULT)
            }
        }
    }

    fn secs(self) -> u64 {
        match self {
            Self::Off => 0,
            Self::Every(period) => period.as_secs(),
        }
    }

    /// When the next refetch is due, if any: a jittered period from now, or
    /// sooner once a refusal is due again.
    fn due(self, refused_due: Option<Instant>) -> Option<Instant> {
        let Self::Every(period) = self else {
            return None;
        };
        let due = Instant::now() + jittered(period, 4);
        // One already past is due at once: no Fetch has been answered since
        // it fell due, or `refused_due` would have retired it.
        Some(refused_due.map_or(due, |refused| due.min(refused)))
    }

    /// How long a refetch's unanswered pass waits at most before the next:
    /// never more often than a wake's, nor less often than refetches.
    fn retry_max(self) -> Duration {
        match self {
            Self::Off => FETCH_RETRY_MAX,
            Self::Every(period) => period.max(FETCH_RETRY_MAX),
        }
    }
}

/// `period`, plus or minus up to `1 / fraction` of it, uniformly, so workers
/// started together drift apart.
fn jittered(period: Duration, fraction: u32) -> Duration {
    jittered_up_to(period, fraction, Duration::MAX)
}

/// [`jittered`], drawn only from the part of its range not past `max`, so a
/// wait at the cap still spreads out below it.
fn jittered_up_to(period: Duration, fraction: u32, max: Duration) -> Duration {
    // Whole milliseconds keep this integer-only; the period is at most a day.
    let spread =
        Duration::from_millis(u64::try_from((period / fraction).as_millis()).unwrap_or(u64::MAX));
    let early = period.saturating_sub(spread).min(max);
    let late = period.saturating_add(spread).min(max);
    let width = u64::try_from((late - early).as_millis()).unwrap_or(u64::MAX);
    early.saturating_add(Duration::from_millis(rand::rng().random_range(0..=width)))
}

/// Start the delivery task, which fetches once at start, on each wake and per
/// `refetch`, and stops when its handle drops; deliveries never overlap, and a
/// refetch is only ever due between them.
pub(crate) fn spawn(
    hops: impl Hops,
    reporting: Report,
    refetch: Refetch,
) -> (Wake, AbortOnDropHandle<()>) {
    let notify = Arc::new(Notify::new());
    let wake = Wake(notify.clone());
    // The startup pass, so work already pending needs no wake.
    wake.wake();
    let hops = Remembering::new(hops);
    let delivery = tokio::spawn(async move {
        loop {
            let due = refetch.due(hops.refused_due());
            let mut cause = tokio::select! {
                biased;
                () = notify.notified() => Cause::Wake,
                () = sleep_until(due) => Cause::Timer,
            };
            // A wake, or a refetch, stays pending until a pass's hops are
            // answered.
            let mut retry_in = FETCH_RETRY_FIRST;
            let mut repeat = false;
            while let Err(Unanswered(hop, error)) = deliver(&hops, reporting, cause).await {
                // A peer that keeps refusing is retried at the cap; once is
                // enough to say so.
                if repeat {
                    tracing::debug!(hop, %error, ?cause, "firewall rules hop unanswered again");
                } else {
                    tracing::warn!(hop, %error, ?cause, "firewall rules hop unanswered; retrying");
                }
                repeat = true;
                // Refetches retry jittered, and only as often as they come, so
                // an outage costs each worker one Fetch a period and their
                // refetches stay spread out; the jitter never waits past the
                // period.
                let (wait, retry_max) = match cause {
                    Cause::Wake => (retry_in, FETCH_RETRY_MAX),
                    Cause::Timer => {
                        let retry_max = refetch.retry_max();
                        (jittered_up_to(retry_in, 5, retry_max), retry_max)
                    }
                };
                tokio::select! {
                    () = tokio::time::sleep(wait) => {}
                    () = notify.notified() => cause = Cause::Wake,
                }
                let retry_max = if cause == Cause::Wake {
                    FETCH_RETRY_MAX
                } else {
                    retry_max
                };
                retry_in = retry_in.saturating_mul(2).min(retry_max);
            }
        }
    });
    (wake, AbortOnDropHandle::new(delivery))
}

/// Until `due`, or forever without one.
async fn sleep_until(due: Option<Instant>) {
    match due {
        Some(due) => tokio::time::sleep_until(due).await,
        None => std::future::pending().await,
    }
}

/// What names an assignment node-ctl synced: the Fetch's node ID, and the
/// assignment's generation and revision.
#[derive(Clone, Debug, Eq, PartialEq)]
struct Synced {
    node_id: String,
    generation: u64,
    revision_id: String,
}

impl Synced {
    fn of(node_id: &str, assignment: &FirewallRulesAssignment) -> Self {
        Self {
            node_id: node_id.to_owned(),
            generation: assignment.generation,
            revision_id: assignment.revision_id.clone(),
        }
    }
}

/// node-manager's answer to the last assignment it was sent.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Answer {
    Accepted,
    /// Its trial refused it; synced again by a refetch only once due.
    Refused {
        due: Instant,
        backoff: Duration,
    },
}

/// Whether a refetch syncs what it fetched.
#[derive(Debug, Eq, PartialEq)]
enum Recall {
    /// node-manager hasn't answered for it, or its refusal is due again.
    Unanswered,
    Accepted,
    /// Refused and not due again yet.
    Refused,
}

/// `Hops` that remember node-manager's answer to the last assignment synced,
/// from its reply alone: one that never comes, a failed Sync, or a reply for
/// another generation remembers nothing, so the next refetch syncs again. A
/// question sent alone that gets no observation forgets it too.
struct Remembering<H> {
    hops: H,
    last: std::sync::Mutex<Option<(Synced, Answer)>>,
    /// When the last Fetch was answered.
    fetched: std::sync::Mutex<Option<Instant>>,
}

impl<H> Remembering<H> {
    fn new(hops: H) -> Self {
        Self {
            hops,
            last: std::sync::Mutex::new(None),
            fetched: std::sync::Mutex::new(None),
        }
    }

    fn last(&self) -> std::sync::MutexGuard<'_, Option<(Synced, Answer)>> {
        self.last
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn fetched(&self) -> std::sync::MutexGuard<'_, Option<Instant>> {
        self.fetched
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn recall(&self, node_id: &str, assignment: &FirewallRulesAssignment) -> Recall {
        match &*self.last() {
            Some((synced, answer)) if *synced == Synced::of(node_id, assignment) => match answer {
                Answer::Accepted => Recall::Accepted,
                Answer::Refused { due, .. } if Instant::now() < *due => Recall::Refused,
                Answer::Refused { .. } => Recall::Unanswered,
            },
            _ => Recall::Unanswered,
        }
    }

    /// When the remembered refusal is due again, until a Fetch is answered
    /// at or after then, even once it has passed: a Fetch answered just
    /// before it found it not yet due, and the next is due then, not a period
    /// later. One answered after it has seen it due, or another assignment.
    fn refused_due(&self) -> Option<Instant> {
        // Copied out, so the two locks are never held together.
        let due = match &*self.last() {
            Some((_, Answer::Refused { due, .. })) => *due,
            _ => return None,
        };
        self.fetched()
            .is_none_or(|fetched| fetched < due)
            .then_some(due)
    }

    /// Whether `node_id` and `assignment` differ from the last assignment
    /// synced, which a refetch finding means a wake never came.
    fn moved(&self, node_id: &str, assignment: Option<&FirewallRulesAssignment>) -> Option<u64> {
        let last = self.last();
        let (synced, _) = last.as_ref()?;
        let moved = assignment.is_none_or(|assignment| *synced != Synced::of(node_id, assignment));
        moved.then_some(synced.generation)
    }
}

impl<H: Hops> Hops for Remembering<H> {
    async fn fetch(&self) -> Result<FetchFirewallRulesResponse, Status> {
        let fetched = self.hops.fetch().await;
        if fetched.is_ok() {
            *self.fetched() = Some(Instant::now());
        }
        fetched
    }

    async fn sync(
        &self,
        request: node_manager::SyncFirewallRulesRequest,
        budget: Duration,
    ) -> Result<node_manager::SyncFirewallRulesResponse, Status> {
        let Some(assignment) = &request.assignment else {
            // A question about the accepted generation that node-manager
            // can't answer, or refuses, says its state may not be what this
            // remembers, as after its record was lost: forgotten, so the next
            // refetch delivers in full. Taken first, as below.
            let before = self.last().take();
            let reply = self.hops.sync(request, budget).await;
            if matches!(&reply, Ok(reply) if reply.observation.is_some()) {
                *self.last() = before;
            }
            return reply;
        };
        let synced = Synced {
            node_id: request.node_id.clone(),
            generation: assignment.generation,
            revision_id: assignment.revision_id.clone(),
        };
        // Taken before the call, since a timeout drops it unanswered.
        let before = self.last().take();
        let reply = self.hops.sync(request, budget).await;
        let answer = match &reply {
            Ok(reply) if !reply.install_refused.is_empty() => {
                let again = match before {
                    Some((last, Answer::Refused { backoff, .. })) if last == synced => {
                        Some(backoff)
                    }
                    _ => None,
                };
                let backoff = again.map_or(REFUSED_RETRY_FIRST, |backoff| {
                    backoff.saturating_mul(2).min(REFUSED_RETRY_MAX)
                });
                // Once per assignment is enough to say so.
                if again.is_some() {
                    tracing::debug!(
                        generation = synced.generation,
                        install_refused = reply.install_refused,
                        retry_in_secs = backoff.as_secs(),
                        "node-manager refused the firewall rules again"
                    );
                } else {
                    tracing::warn!(
                        generation = synced.generation,
                        revision_id = synced.revision_id,
                        install_refused = reply.install_refused,
                        retry_in_secs = backoff.as_secs(),
                        "node-manager refused the firewall rules; a refetch retries them"
                    );
                }
                // Only the wait is jittered; the backoff it doubles isn't.
                Some(Answer::Refused {
                    due: Instant::now() + jittered(backoff, 5),
                    backoff,
                })
            }
            Ok(reply) if reply.accepted_generation == Some(synced.generation) => {
                Some(Answer::Accepted)
            }
            _ => None,
        };
        *self.last() = answer.map(|answer| (synced, answer));
        reply
    }

    fn report(
        &self,
        request: ReportFirewallRulesRequest,
    ) -> impl Future<Output = Result<ReportFirewallRulesResponse, Status>> + Send {
        self.hops.report(request)
    }
}

/// The pending round a pass asks about, and when its answer stops counting.
struct Question {
    round: u64,
    generation: u64,
    deadline: Instant,
}

impl Question {
    /// The question a pass asks about `pending`, and its Sync's budget: asked
    /// only while the round leaves its answer at least an assignment's
    /// budget, read once so the Sync gets the budget that admitted it.
    fn asked(pending: Option<FirewallRulesPendingRound>) -> Option<(Self, Duration)> {
        pending.and_then(Self::of).and_then(|question| {
            let budget = question.observe_budget();
            (budget >= SYNC_BUDGET).then_some((question, budget))
        })
    }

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
async fn deliver<H: Hops>(
    hops: &Remembering<H>,
    reporting: Report,
    cause: Cause,
) -> Result<(), Unanswered> {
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
    // Read once, so the Sync asks what admitted it, with the budget that did.
    let mut question = Question::asked(pending_round);
    let assignment = match cause {
        Cause::Wake => assignment,
        Cause::Timer => {
            if let Some(synced) = hops.moved(&node_id, assignment.as_ref()) {
                tracing::info!(
                    synced,
                    fetched = assignment.as_ref().map(|assignment| assignment.generation),
                    "firewall rules refetch found an assignment no wake delivered"
                );
            }
            // Whether the question is about the fetched generation.
            // node-manager answers one about another, as an abort leaves
            // pending, with no observation, alone or after a refused trial.
            let generation = assignment.as_ref().map(|it| it.generation);
            let about_it = question
                .as_ref()
                .is_some_and(|(asked, _)| Some(asked.generation) == generation);
            match assignment.as_ref().map(|it| hops.recall(&node_id, it)) {
                // A question about it still goes, alone, so no delivery
                // restarts the pass; one about another isn't asked, since its
                // missing observation would forget the acceptance.
                Some(Recall::Accepted) => {
                    if !about_it && let Some((asked, _)) = question.take() {
                        tracing::debug!(
                            round = asked.round,
                            asked = asked.generation,
                            accepted = generation,
                            "firewall round about another generation not asked"
                        );
                    }
                    None
                }
                // node-manager answers a refused generation's question only
                // with its delivery, so a question this pass asks about that
                // generation brings the delivery forward; a round too old to
                // ask, or one about another generation, doesn't.
                Some(Recall::Refused) if !about_it => return Ok(()),
                _ => assignment,
            }
        }
    };
    sync_and_report(hops, reporting, node_id, assignment, question).await
}

/// Sync what a Fetch answered and report node-manager's answer to its round.
/// Every refusal is retried: node-manager can come to accept without a wake,
/// by a restart with its binding on, an upgrade or a deleted record. A
/// ruleset node-manager tried and refused is an answer, not a refusal: the
/// control plane's next round, or a [`Refetch`] once its backoff is due,
/// delivers it again.
async fn sync_and_report(
    hops: &impl Hops,
    reporting: Report,
    node_id: String,
    assignment: Option<FirewallRulesAssignment>,
    question: Option<(Question, Duration)>,
) -> Result<(), Unanswered> {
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
        Refetch::Off,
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
