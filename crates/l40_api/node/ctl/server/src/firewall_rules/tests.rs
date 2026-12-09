use pplx_space_host_layout::identities::{LinuxUser, users};
use pplx_space_node_api_client::proto::node_ctl_server::NodeCtl as _;
use pplx_space_node_api_client::proto::{
    StateReconciliationReason as Reason, TriggerStateReconciliationRequest,
};
use pplx_space_node_mgr_client::proto::{
    FirewallRulesCensus as Census, FirewallRulesCensusGap, FirewallRulesCensusGapKind as Gap,
    FirewallRulesSlotEvidence, FirewallRulesSlotOutcome as Slot,
    FirewallRulesSlotReason as SlotReason,
};
use pplx_space_uds_peer_auth::PeerIdentity;
use tokio::sync::{mpsc, oneshot};

use super::*;
use crate::{NodeCtlService, WorkItem};

mod refetch;

/// Past twice the longest hop's bound: what hasn't happened by then won't.
const QUIET: Duration = Duration::from_secs(240);
const NODE: &str = "node-from-fetch";

type Reply<T> = oneshot::Sender<Result<T, Status>>;

#[derive(Debug)]
enum Call {
    Fetch(Reply<FetchFirewallRulesResponse>),
    Sync(
        node_manager::SyncFirewallRulesRequest,
        Duration,
        Reply<node_manager::SyncFirewallRulesResponse>,
    ),
    Report(
        ReportFirewallRulesRequest,
        Reply<ReportFirewallRulesResponse>,
    ),
}

/// Hands each hop to the test, which answers as the control plane and as
/// node-manager; a dropped reply never answers.
struct Scripted(mpsc::UnboundedSender<Call>);

async fn answer<T>(answer: oneshot::Receiver<Result<T, Status>>) -> Result<T, Status> {
    match answer.await {
        Ok(result) => result,
        Err(_dropped) => std::future::pending().await,
    }
}

impl Hops for Scripted {
    async fn fetch(&self) -> Result<FetchFirewallRulesResponse, Status> {
        let (reply, receiver) = oneshot::channel();
        self.0.send(Call::Fetch(reply)).expect("test is listening");
        answer(receiver).await
    }

    async fn sync(
        &self,
        request: node_manager::SyncFirewallRulesRequest,
        budget: Duration,
    ) -> Result<node_manager::SyncFirewallRulesResponse, Status> {
        let (reply, receiver) = oneshot::channel();
        self.0
            .send(Call::Sync(request, budget, reply))
            .expect("test is listening");
        answer(receiver).await
    }

    async fn report(
        &self,
        request: ReportFirewallRulesRequest,
    ) -> Result<ReportFirewallRulesResponse, Status> {
        let (reply, receiver) = oneshot::channel();
        self.0
            .send(Call::Report(request, reply))
            .expect("test is listening");
        answer(receiver).await
    }
}

/// The real handler with delivery on, and what reaches each side of it.
struct Node {
    service: NodeCtlService,
    calls: mpsc::UnboundedReceiver<Call>,
    drains: mpsc::Receiver<WorkItem>,
    _delivery: AbortOnDropHandle<()>,
}

impl Node {
    /// Delivery on, its startup Fetch not yet answered.
    fn start() -> Self {
        Self::reporting(Report::Send)
    }

    fn reporting(reporting: Report) -> Self {
        Self::delivering(reporting, Refetch::Off)
    }

    fn delivering(reporting: Report, refetch: Refetch) -> Self {
        let (calls_tx, calls) = mpsc::unbounded_channel();
        let (tx, drains) = mpsc::channel(8);
        let (wake, delivery) = spawn(Scripted(calls_tx), reporting, refetch);
        let service = NodeCtlService::new(
            tx.clone(),
            crate::ClusterReconcileTrigger::new(tx, NODE),
            pplx_space_node_ctl_store::database::SharedConnection::new(
                pplx_space_node_ctl_store::database::Connection::open_in_memory(),
            ),
            Some(wake),
        );
        Self {
            service,
            calls,
            drains,
            _delivery: delivery,
        }
    }

    async fn trigger(
        &self,
        caller: LinuxUser,
        reasons: &[Reason],
        diagnostic: &str,
    ) -> Result<(), Status> {
        let mut request = Request::new(TriggerStateReconciliationRequest {
            reasons: reasons.iter().map(|reason| *reason as i32).collect(),
            diagnostic_reason: diagnostic.to_string(),
        });
        request.extensions_mut().insert(PeerIdentity::new(
            caller.uid,
            caller.primary_group.gid,
            None,
        ));
        tokio::time::timeout(QUIET, self.service.trigger_state_reconciliation(request))
            .await
            .expect("the handler doesn't wait on delivery")
            .map(drop)
    }

    async fn wake(&self) {
        self.trigger(users::SPACE_NODEAPI, &[Reason::FirewallRulesChanged], "")
            .await
            .expect("node-api may wake node-ctl");
    }

    async fn next(&mut self) -> Call {
        tokio::time::timeout(QUIET, self.calls.recv())
            .await
            .expect("a hop within the quiet window")
            .expect("delivery task alive")
    }

    async fn fetch(&mut self) -> Reply<FetchFirewallRulesResponse> {
        let Call::Fetch(reply) = self.next().await else {
            panic!("expected a fetch")
        };
        reply
    }

    async fn sync(
        &mut self,
    ) -> (
        node_manager::SyncFirewallRulesRequest,
        Reply<node_manager::SyncFirewallRulesResponse>,
    ) {
        let (request, reply, _) = self.sync_within().await;
        (request, reply)
    }

    /// The next Sync, and the budget it gave node-manager.
    async fn sync_within(
        &mut self,
    ) -> (
        node_manager::SyncFirewallRulesRequest,
        Reply<node_manager::SyncFirewallRulesResponse>,
        Duration,
    ) {
        let Call::Sync(request, budget, reply) = self.next().await else {
            panic!("expected a sync")
        };
        (request, reply, budget)
    }

    /// Started, its startup Fetch answered with nothing to do.
    async fn started() -> Self {
        let mut node = Self::start();
        node.fetch().await.send(Ok(nothing())).unwrap();
        node
    }

    async fn report(
        &mut self,
    ) -> (
        ReportFirewallRulesRequest,
        Reply<ReportFirewallRulesResponse>,
    ) {
        let Call::Report(request, reply) = self.next().await else {
            panic!("expected a report")
        };
        (request, reply)
    }

    /// A wake whose Fetch answers `fetched`.
    async fn fetched(&mut self, fetched: FetchFirewallRulesResponse) {
        self.wake().await;
        self.fetch().await.send(Ok(fetched)).unwrap();
    }

    async fn quiet(&mut self) {
        let call = tokio::time::timeout(QUIET, self.calls.recv()).await;
        assert!(call.is_err(), "unexpected hop: {call:?}");
    }
}

/// Fetch's answer with no assignment and no round.
fn nothing() -> FetchFirewallRulesResponse {
    FetchFirewallRulesResponse {
        node_id: NODE.to_string(),
        assignment: None,
        pending_round: None,
    }
}

/// Fetch's answer with only `pending` pending.
fn asked(pending: FirewallRulesPendingRound) -> FetchFirewallRulesResponse {
    FetchFirewallRulesResponse {
        pending_round: Some(pending),
        ..nothing()
    }
}

/// Round `round` about `generation`, issued `age` ago.
fn round(round: u64, generation: u64, age: Duration) -> FirewallRulesPendingRound {
    FirewallRulesPendingRound {
        round,
        issued_at: Some((SystemTime::now() - age).into()),
        assignment_generation: Some(generation),
    }
}

/// The Sync asking only `round` about `generation`.
fn asking(round: u64, generation: u64) -> node_manager::SyncFirewallRulesRequest {
    node_manager::SyncFirewallRulesRequest {
        node_id: NODE.to_string(),
        assignment: None,
        question: Some(node_manager::FirewallRulesQuestion {
            round: Some(round),
            assignment_generation: Some(generation),
        }),
    }
}

/// An unfavorable, incomplete answer to `round` about `generation`: slot 1 is
/// verified, slot 3 enforces other rules, slot 9 is unread, and three managed
/// namespaces are no slot's.
fn answered(round: u64, generation: u64) -> node_manager::SyncFirewallRulesResponse {
    let slot =
        |slot_id, slot_generation, outcome: Slot, reason: SlotReason| FirewallRulesSlotEvidence {
            slot_id: Some(slot_id),
            slot_generation: Some(slot_generation),
            outcome: outcome.into(),
            reason: reason.into(),
            error: String::new(),
        };
    let observation = node_manager::FirewallRulesObservation {
        node_id: NODE.to_string(),
        round: Some(round),
        assignment_generation: Some(generation),
        revision_id: format!("00000000-0000-4000-8000-{generation:012}"),
        manager_epoch: Some(1),
        census: Census::Incomplete.into(),
        census_gaps: vec![FirewallRulesCensusGap {
            kind: Gap::Unread.into(),
            slot_id: Some(9),
        }],
        slots: vec![
            slot(1, 4, Slot::Verified, SlotReason::Unspecified),
            slot(3, 5, Slot::Failed, SlotReason::RulesMismatch),
            slot(9, 2, Slot::Unknown, SlotReason::Unconfirmed),
        ],
        extra_namespaces: Some(3),
        install_refused: String::new(),
    };
    node_manager::SyncFirewallRulesResponse {
        observation: Some(observation),
        ..Default::default()
    }
}

/// The Report of `answered(round, generation)`.
fn reported(round: u64, generation: u64) -> ReportFirewallRulesRequest {
    let observation = answered(round, generation).observation.unwrap();
    ReportFirewallRulesRequest {
        node_id: NODE.to_string(),
        round: Some(round),
        assignment_generation: Some(generation),
        revision_id: format!("00000000-0000-4000-8000-{generation:012}"),
        manager_epoch: Some(1),
        census: Census::Incomplete.into(),
        census_gaps: observation.census_gaps,
        slots: observation.slots,
        extra_namespaces: Some(3),
        install_refused: String::new(),
    }
}

fn outcome(outcome: FirewallRulesReportOutcome) -> Result<ReportFirewallRulesResponse, Status> {
    Ok(ReportFirewallRulesResponse {
        outcome: outcome.into(),
    })
}

/// Fetch's answer assigning `revision` at `generation`, and the Sync it must
/// become.
fn assigned(
    generation: u64,
    revision: &str,
) -> (
    FetchFirewallRulesResponse,
    node_manager::SyncFirewallRulesRequest,
) {
    let revision_id = format!("00000000-0000-4000-8000-{generation:012}");
    (
        FetchFirewallRulesResponse {
            node_id: NODE.to_string(),
            assignment: Some(FirewallRulesAssignment {
                generation,
                revision_id: revision_id.clone(),
                revision: revision.to_string(),
            }),
            pending_round: None,
        },
        node_manager::SyncFirewallRulesRequest {
            node_id: NODE.to_string(),
            assignment: Some(node_manager::FirewallRulesAssignment {
                generation,
                revision_id,
                revision: revision.to_string(),
            }),
            question: None,
        },
    )
}

#[tokio::test(start_paused = true)]
async fn a_wake_during_delivery_fetches_once_more_and_only_typed_authorized_wakes_count() {
    let mut node = Node::started().await;
    let (b, sync_b) = assigned(2, "revision B");
    let (c, sync_c) = assigned(3, "revision C");

    // Alongside the firewall reason, an ordinary reason still drains.
    node.trigger(
        users::SPACE_NODEAPI,
        &[Reason::FirewallRulesChanged, Reason::NodeUpdated],
        "",
    )
    .await
    .unwrap();
    assert!(matches!(
        tokio::time::timeout(QUIET, node.drains.recv()).await,
        Ok(Some(WorkItem::DrainClusterQueue))
    ));
    node.fetch().await.send(Ok(b)).unwrap();
    let (request, held_b) = node.sync().await;
    assert_eq!(request, sync_b);

    // C is current by the time any of these wakes is answered.
    for _ in 0..3 {
        node.wake().await;
    }
    held_b.send(Ok(Default::default())).unwrap();
    node.fetch().await.send(Ok(c)).unwrap();
    let (request, reply) = node.sync().await;
    assert_eq!(request, sync_c);
    reply.send(Ok(Default::default())).unwrap();

    // A same-spelled diagnostic, an ordinary reason and a refused caller.
    node.trigger(users::SPACE_NODEAPI, &[], "firewall_rules_changed")
        .await
        .unwrap();
    node.trigger(users::SPACE_NODEAPI, &[Reason::NodeUpdated], "")
        .await
        .unwrap();
    node.trigger(users::SPACE_SBXMGR, &[Reason::FirewallRulesChanged], "")
        .await
        .unwrap_err();
    node.quiet().await;
}

/// A Sync that fails, a refusal too, or never answers leaves its pass
/// unfinished: the pass is fetched again on a failed Fetch's backoff, and
/// what that Fetch answers is synced. Catches a failed or timed-out Sync
/// taken as delivered, a retry without the backoff, one whose delay doesn't
/// double or start over, ignores a wake, or resends the old request.
#[tokio::test(start_paused = true)]
async fn an_unanswered_sync_is_fetched_and_synced_again() {
    let mut node = Node::started().await;
    let (empty, sync_empty) = assigned(1, r#"{"schema_version":1,"rules":[]}"#);
    let (b, sync_b) = assigned(2, "revision B");

    // A round without its issue time can't be bounded, so it isn't asked about.
    let mut undated = round(1, 1, Duration::ZERO);
    undated.issued_at = None;
    node.fetched(asked(undated)).await;

    // An empty ruleset is an instruction. A node-manager without its binding
    // refuses until it restarts with it, which wakes nothing.
    node.fetched(empty.clone()).await;
    let (request, reply) = node.sync().await;
    assert_eq!(request, sync_empty);
    reply
        .send(Err(Status::failed_precondition("no binding")))
        .unwrap();
    let failed_at = Instant::now();
    node.fetch().await.send(Ok(empty)).unwrap();
    assert_eq!(failed_at.elapsed(), FETCH_RETRY_FIRST);
    let (request, reply) = node.sync().await;
    assert_eq!(request, sync_empty);
    reply
        .send(Err(Status::unavailable("node-manager restarting")))
        .unwrap();

    // The retry syncs what its own Fetch answers.
    let failed_at = Instant::now();
    node.fetch().await.send(Ok(b.clone())).unwrap();
    assert_eq!(failed_at.elapsed(), 2 * FETCH_RETRY_FIRST);
    let (request, reply) = node.sync().await;
    assert_eq!(request, sync_b);
    reply.send(Ok(Default::default())).unwrap();
    node.quiet().await;

    // A Sync that never answers times out on its own budget, and the delay
    // starts over.
    node.fetched(b.clone()).await;
    let synced_at = Instant::now();
    let _never_answered = node.sync().await;
    node.fetch().await.send(Ok(b.clone())).unwrap();
    assert_eq!(
        synced_at.elapsed(),
        SYNC_BUDGET + CONNECT_MARGIN + FETCH_RETRY_FIRST
    );
    let (request, reply) = node.sync().await;
    assert_eq!(request, sync_b);
    reply
        .send(Err(Status::unavailable("node-manager restarting")))
        .unwrap();

    let failed_at = Instant::now();
    node.wake().await;
    node.fetch().await.send(Ok(b)).unwrap();
    assert_eq!(
        failed_at.elapsed(),
        Duration::ZERO,
        "a wake retries at once"
    );
    let (request, reply) = node.sync().await;
    assert_eq!(request, sync_b);
    reply.send(Ok(Default::default())).unwrap();
    node.quiet().await;
}

/// A Fetch that fails, the startup one included, is retried after a wait
/// that doubles up to its cap, and a wake ends a wait early. An answered
/// Fetch ends the retries, and the next failure, a timeout too, waits the
/// first delay again. Catches a failed or timed-out Fetch that drops its
/// wake, a wait that doesn't double, isn't capped, or ignores a wake, a retry
/// after an answer, and a delay carried over from an earlier failure.
#[tokio::test(start_paused = true)]
async fn a_failed_fetch_is_retried_until_one_is_answered() {
    let mut node = Node::start();
    let failed = || Err(Status::unavailable("cluster API down"));
    let mut fetch = node.fetch().await;
    for delay in [1, 2, 4, 8, 16, 32, 60, 60].map(Duration::from_secs) {
        fetch.send(failed()).unwrap();
        let failed_at = Instant::now();
        fetch = node.fetch().await;
        assert_eq!(failed_at.elapsed(), delay);
    }

    fetch.send(failed()).unwrap();
    let failed_at = Instant::now();
    node.wake().await;
    fetch = node.fetch().await;
    assert_eq!(
        failed_at.elapsed(),
        Duration::ZERO,
        "a wake retries at once"
    );

    fetch.send(Ok(nothing())).unwrap();
    node.quiet().await;

    // A Fetch that never answers fails on its timeout, and the delay starts over.
    node.wake().await;
    let woken_at = Instant::now();
    drop(node.fetch().await);
    node.fetch().await.send(Ok(nothing())).unwrap();
    assert_eq!(
        woken_at.elapsed(),
        FETCH_BUDGET + CONNECT_MARGIN + FETCH_RETRY_FIRST
    );
    node.quiet().await;
}

// Catches a pending round left for a later wake, a question inferred for an
// older peer's round, a generation rewritten, a refusal in a reply retried,
// or a report of a refusal, of an answer to another round, node or
// generation, or of a failed Sync.
#[tokio::test(start_paused = true)]
async fn only_an_answer_to_the_fetched_question_is_reported() {
    use FirewallRulesReportOutcome::Accepted;
    let mut node = Node::start();
    let (assignment, sync_assignment) = assigned(13, "revision C");
    let age = Duration::from_secs(5);

    // Pending before start: the startup Fetch asks it.
    node.fetch()
        .await
        .send(Ok(asked(round(7, 12, age))))
        .unwrap();
    let (request, reply) = node.sync().await;
    assert_eq!(request, asking(7, 12));
    let refused = node_manager::SyncFirewallRulesResponse {
        unanswered: "refused".into(),
        ..Default::default()
    };
    reply.send(Ok(refused)).unwrap();
    // A refusal in a reply is an answer, so the pass is done.
    node.quiet().await;

    // Both, neither rewritten, and answers to anything else.
    let both = FetchFirewallRulesResponse {
        pending_round: Some(round(8, 12, age)),
        ..assignment.clone()
    };
    let mut other_node = answered(8, 12);
    other_node.observation.as_mut().unwrap().node_id = "another-node".into();
    let other_answers = [
        Ok(answered(7, 12)),
        Ok(answered(8, 13)),
        Ok(other_node),
        Err(Status::unavailable("node-manager restarting")),
    ];
    for other in other_answers {
        node.fetched(both.clone()).await;
        let (request, reply) = node.sync().await;
        assert_eq!(
            request,
            node_manager::SyncFirewallRulesRequest {
                question: asking(8, 12).question,
                ..sync_assignment.clone()
            }
        );
        reply.send(other).unwrap();
    }

    // An older peer's round has no generation, so only the assignment goes.
    let mut older = round(8, 12, age);
    older.assignment_generation = None;
    node.fetched(FetchFirewallRulesResponse {
        pending_round: Some(older),
        ..assignment
    })
    .await;
    let (request, reply) = node.sync().await;
    assert_eq!(request, sync_assignment);
    reply.send(Ok(answered(8, 12))).unwrap();

    node.fetched(asked(round(9, 12, age))).await;
    let (request, reply) = node.sync().await;
    assert_eq!(request, asking(9, 12));
    reply.send(Ok(answered(9, 12))).unwrap();
    let (report, reply) = node.report().await;
    assert_eq!(report, reported(9, 12));
    reply.send(outcome(Accepted)).unwrap();
    node.quiet().await;
}

// Catches a lost acknowledgement taken as delivery or answered with a Sync, a
// resend that changes the evidence, unbounded resends, a refusal or an older
// control plane's UNIMPLEMENTED resent rather than fetched again, or a delayed
// answer relabeled as the newer round.
#[tokio::test(start_paused = true)]
async fn only_the_same_report_is_resent_and_only_for_a_lost_answer() {
    use FirewallRulesReportOutcome::{Duplicate, NotPending};
    let mut node = Node::started().await;
    let age = Duration::from_secs(5);

    node.fetched(asked(round(7, 12, age))).await;
    let (_, reply) = node.sync().await;
    reply.send(Ok(answered(7, 12))).unwrap();
    // Unanswered, then failed as a commit can be: each is sent again.
    let (first, _lost) = node.report().await;
    let (second, reply) = node.report().await;
    reply.send(Err(Status::internal("commit"))).unwrap();
    let (third, reply) = node.report().await;
    assert_eq!([first, second], [reported(7, 12), reported(7, 12)]);
    assert_eq!(third, reported(7, 12));
    reply.send(outcome(Duplicate)).unwrap();
    node.quiet().await;

    // Two resends at most; then the pass is fetched again.
    node.fetched(asked(round(8, 12, age))).await;
    let (_, reply) = node.sync().await;
    reply.send(Ok(answered(8, 12))).unwrap();
    for _ in 0..3 {
        let (_, reply) = node.report().await;
        reply.send(Err(Status::internal("commit"))).unwrap();
    }
    node.fetch().await.send(Ok(nothing())).unwrap();
    node.quiet().await;
    // An older control plane's UNIMPLEMENTED isn't resent either.
    node.fetched(asked(round(8, 12, age))).await;
    let (_, reply) = node.sync().await;
    reply.send(Ok(answered(8, 12))).unwrap();
    let (_, reply) = node.report().await;
    reply.send(Err(Status::unimplemented("older"))).unwrap();
    node.fetch().await.send(Ok(nothing())).unwrap();
    node.quiet().await;

    // Round 10 opens while round 9's answer is on its way.
    node.fetched(asked(round(9, 12, age))).await;
    let (_, held) = node.sync().await;
    node.wake().await;
    held.send(Ok(answered(9, 12))).unwrap();
    let (late, reply) = node.report().await;
    assert_eq!(late, reported(9, 12));
    reply.send(outcome(NotPending)).unwrap();
    node.fetch()
        .await
        .send(Ok(asked(round(10, 12, age))))
        .unwrap();
    let (request, _) = node.sync().await;
    assert_eq!(request, asking(10, 12));
}

// Catches an observation cut at the assignment's budget or waiting past
// node-manager's limit, a budget the round's age at Fetch doesn't shorten, a
// question asked without time left to report it, a timed-out Sync taken as an
// answer, a round not asked again, or delivery that outlives its handle. Age
// is read from the wall clock, which paused time doesn't move, so each Fetch
// states its round's age.
#[tokio::test(start_paused = true)]
async fn a_rounds_age_at_fetch_bounds_its_observation_and_report() {
    use FirewallRulesReportOutcome::Accepted;
    let mut node = Node::started().await;
    let fresh = Duration::from_secs(100);

    node.fetched(asked(round(7, 12, fresh))).await;
    let (_, reply, budget) = node.sync_within().await;
    assert_eq!(budget, OBSERVE_BUDGET);
    tokio::time::sleep(Duration::from_secs(30)).await;
    reply.send(Ok(answered(7, 12))).unwrap();
    let (report, reply) = node.report().await;
    assert_eq!(report, reported(7, 12));
    reply.send(outcome(Accepted)).unwrap();

    // Too old to report in time, so only the assignment goes.
    let (assignment, sync_assignment) = assigned(12, "revision B");
    node.fetched(FetchFirewallRulesResponse {
        pending_round: Some(round(8, 12, Duration::from_secs(280))),
        ..assignment
    })
    .await;
    let (request, reply, budget) = node.sync_within().await;
    assert_eq!((request, budget), (sync_assignment, SYNC_BUDGET));
    reply.send(Ok(Default::default())).unwrap();

    // An older round leaves its Report time; a Sync that never answers is
    // retried, and the retry asks a round still that old again.
    let older = Duration::from_secs(200);
    node.fetched(asked(round(9, 12, older))).await;
    let (_, _never_answered, budget) = node.sync_within().await;
    assert!(
        (SYNC_BUDGET..OBSERVE_BUDGET).contains(&budget),
        "{budget:?}"
    );
    node.fetch()
        .await
        .send(Ok(asked(round(9, 12, older))))
        .unwrap();
    let (request, reply) = node.sync().await;
    assert_eq!(request, asking(9, 12));
    reply.send(Ok(answered(9, 12))).unwrap();

    // Dropping the handle during a resend's backoff stops every hop.
    let (_, reply) = node.report().await;
    reply.send(Err(Status::internal("commit"))).unwrap();
    // Paused time moves only once delivery idles, here inside the backoff.
    tokio::time::sleep(REPORT_RETRY.initial_delay / 2).await;
    let Node {
        mut calls,
        _delivery,
        ..
    } = node;
    drop(_delivery);
    let next = tokio::time::timeout(QUIET, calls.recv()).await;
    assert!(matches!(next, Ok(None)), "{next:?}");
}

// Catches delivery on by default, for an unrecognized value or another
// variable's name, on a builder or cluster node, or off for a worker that left
// its role unset.
#[tokio::test]
async fn only_an_enabled_worker_delivers() {
    use NodeRole::{Builder, Cluster, Worker};
    let cases = [
        (None, Some(Worker), false),
        (Some(""), Some(Worker), false),
        (Some("maybe"), Some(Worker), false),
        (Some("false"), Some(Worker), false),
        (Some("true"), Some(Worker), true),
        (Some(" On "), Some(Worker), true),
        (Some("true"), None, true),
        (Some("true"), Some(Builder), false),
        (Some("true"), Some(Cluster), false),
    ];
    for (raw, role, expected) in cases {
        let mut env = pplx_space_test_env::TestEnv::default();
        if let Some(raw) = raw {
            env.set("SPACE_NODECTL_FIREWALL_RULES_ENABLED", raw);
        }
        // Dropped at once, which stops it before its first hop.
        let delivery = Delivery::start(&env, role, NODE, pplx_space_node_mgr_client::lazy());
        assert_eq!(delivery.wake().is_some(), expected, "{raw:?} on {role:?}");
    }
}

/// Fails its first hop the way a bug would.
struct Panics;

impl Hops for Panics {
    async fn fetch(&self) -> Result<FetchFirewallRulesResponse, Status> {
        panic!("delivery bug")
    }

    async fn sync(
        &self,
        _: node_manager::SyncFirewallRulesRequest,
        _: Duration,
    ) -> Result<node_manager::SyncFirewallRulesResponse, Status> {
        unreachable!("fetch panics first")
    }

    async fn report(
        &self,
        _: ReportFirewallRulesRequest,
    ) -> Result<ReportFirewallRulesResponse, Status> {
        unreachable!("fetch panics first")
    }
}

// Catches a panic that ends delivery unnoticed, or an end reported early or
// while delivery is off, which would stop a healthy node-ctl.
#[tokio::test(start_paused = true)]
async fn only_a_delivery_task_that_ended_is_detected() {
    let mut off = Delivery(None);
    tokio::time::timeout(QUIET, off.ended())
        .await
        .expect_err("off never ends");
    let mut panicked = Delivery(Some(spawn(Panics, Report::Send, Refetch::Off)));
    let ended = tokio::time::timeout(QUIET, panicked.ended())
        .await
        .expect("a panic ends the task");
    assert!(ended.is_err_and(|error| error.is_panic()));
}

// Catches the hook matched against the wrong identity, or withholding another
// worker's report.
#[test]
fn the_withhold_hook_names_only_this_worker() {
    let cases = [
        (None, None, Report::Send),
        (Some(NODE), None, Report::Withhold),
        (
            Some(" kind-worker "),
            Some(" kind-worker"),
            Report::Withhold,
        ),
        (Some("kind-worker2"), Some("kind-worker"), Report::Send),
        (Some(" "), Some(""), Report::Send),
    ];
    for (hook, node_name, expected) in cases {
        let mut env = pplx_space_test_env::TestEnv::default();
        if let Some(hook) = hook {
            env.set("SPACE_NODECTL_TEST_FIREWALL_RULES_WITHHOLD_REPORT", hook);
        }
        if let Some(node_name) = node_name {
            env.set("SPACE_K8S_NODE_NAME", node_name);
        }
        assert_eq!(Report::from_env(&env, NODE), expected, "{hook:?}");
    }
}

// Catches a withheld report still sent, its Fetch or Sync skipped, or delivery
// stopping after it.
#[tokio::test(start_paused = true)]
async fn a_withheld_report_is_never_sent() {
    let mut node = Node::reporting(Report::Withhold);
    node.fetch().await.send(Ok(nothing())).unwrap();
    let age = Duration::from_secs(5);
    for number in [7, 8] {
        node.fetched(asked(round(number, 12, age))).await;
        let (request, reply) = node.sync().await;
        assert_eq!(request, asking(number, 12));
        reply.send(Ok(answered(number, 12))).unwrap();
        node.quiet().await;
    }
}

/// Each attempt at `report`, all failing with `error`.
async fn fails_after_resends(
    node: &mut Node,
    report: ReportFirewallRulesRequest,
    error: impl Fn() -> Result<ReportFirewallRulesResponse, Status>,
) {
    for _ in 0..=REPORT_RETRY.max_retries {
        let (sent, reply) = node.report().await;
        assert_eq!(sent, report);
        reply.send(error()).unwrap();
    }
}

/// A Report that still fails after its resends, as while the control plane
/// restarts, leaves its pass unfinished: the pass is fetched again on the
/// Fetch backoff, a wake ends the wait, and the retry follows what its own
/// Fetch answers until a Report is answered or no round is left to report in
/// time. Catches a failed Report taken as final, a retry without the backoff
/// or one that ignores a wake, a retry that reports from memory rather than
/// asking what the Fetch asks, a retry that asks a round too old to report
/// (the gate that ends the loop), and an answer after a retry not taken as
/// final.
#[tokio::test(start_paused = true)]
async fn a_failed_report_is_fetched_again_until_its_round_is_too_old() {
    use FirewallRulesReportOutcome::{Accepted, Conflict};
    let mut node = Node::started().await;
    let age = Duration::from_secs(5);
    let (assignment, sync_assignment) = assigned(12, "revision B");
    let restarting = || Err(Status::unavailable("cluster API restarting"));
    // Retried with the same evidence while the round is still asked.
    node.fetched(asked(round(7, 12, age))).await;
    let (_, reply) = node.sync().await;
    reply.send(Ok(answered(7, 12))).unwrap();
    for delay in [1, 2].map(Duration::from_secs) {
        fails_after_resends(&mut node, reported(7, 12), restarting).await;
        let failed_at = Instant::now();
        node.fetch()
            .await
            .send(Ok(asked(round(7, 12, age))))
            .unwrap();
        assert_eq!(failed_at.elapsed(), delay);
        let (request, reply) = node.sync().await;
        assert_eq!(request, asking(7, 12));
        reply.send(Ok(answered(7, 12))).unwrap();
    }

    // A status the helper doesn't resend fails at once, and a wake ends the
    // wait. By then the round is too old to report in time, so only the
    // assignment goes and the pass is done.
    let (report, reply) = node.report().await;
    assert_eq!(report, reported(7, 12));
    reply
        .send(Err(Status::permission_denied("not yet")))
        .unwrap();
    let failed_at = Instant::now();
    node.wake().await;
    node.fetch()
        .await
        .send(Ok(FetchFirewallRulesResponse {
            pending_round: Some(round(7, 12, Duration::from_secs(280))),
            ..assignment.clone()
        }))
        .unwrap();
    assert_eq!(
        failed_at.elapsed(),
        Duration::ZERO,
        "a wake retries at once"
    );
    let (request, reply, budget) = node.sync_within().await;
    assert_eq!((request, budget), (sync_assignment.clone(), SYNC_BUDGET));
    reply.send(Ok(Default::default())).unwrap();
    node.quiet().await;

    // A Report stored behind lost replies: the retry's Fetch has no round, so
    // nothing is reported again.
    node.fetched(asked(round(8, 12, age))).await;
    let (_, reply) = node.sync().await;
    reply.send(Ok(answered(8, 12))).unwrap();
    let lost = || Err(Status::deadline_exceeded("reply lost"));
    fails_after_resends(&mut node, reported(8, 12), lost).await;
    node.fetch().await.send(Ok(assignment.clone())).unwrap();
    let (request, reply) = node.sync().await;
    assert_eq!(request, sync_assignment);
    reply.send(Ok(Default::default())).unwrap();
    node.quiet().await;

    // A round replaced meanwhile: the retry asks and reports the new one only.
    node.fetched(asked(round(9, 12, age))).await;
    let (_, reply) = node.sync().await;
    reply.send(Ok(answered(9, 12))).unwrap();
    fails_after_resends(&mut node, reported(9, 12), restarting).await;
    node.fetch()
        .await
        .send(Ok(asked(round(10, 12, age))))
        .unwrap();
    let (request, reply) = node.sync().await;
    assert_eq!(request, asking(10, 12));
    reply.send(Ok(answered(10, 12))).unwrap();
    let (report, reply) = node.report().await;
    assert_eq!(report, reported(10, 12));
    reply.send(outcome(Accepted)).unwrap();
    node.quiet().await;

    // An answer to a retried Report is final, even one that isn't acceptance.
    node.fetched(asked(round(11, 12, age))).await;
    let (_, reply) = node.sync().await;
    reply.send(Ok(answered(11, 12))).unwrap();
    fails_after_resends(&mut node, reported(11, 12), restarting).await;
    node.fetch()
        .await
        .send(Ok(asked(round(11, 12, age))))
        .unwrap();
    let (_, reply) = node.sync().await;
    reply.send(Ok(answered(11, 12))).unwrap();
    let (report, reply) = node.report().await;
    assert_eq!(report, reported(11, 12));
    reply.send(outcome(Conflict)).unwrap();
    node.quiet().await;
}
