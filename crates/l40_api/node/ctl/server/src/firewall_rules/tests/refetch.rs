//! Refetches: the passes node-ctl starts itself when no wake comes.

use super::*;

/// Shorter than [`QUIET`], so a refetch comes within a hop's wait.
const PERIOD: Duration = Duration::from_secs(100);
const EARLIEST: Duration = Duration::from_secs(75);
const LATEST: Duration = Duration::from_secs(125);

impl Node {
    fn refetching() -> Self {
        Self::delivering(Report::Send, Refetch::Every(PERIOD))
    }

    /// The next hop is a refetch's Fetch, a jittered period after `since`.
    async fn refetch(&mut self, since: Instant) -> Reply<FetchFirewallRulesResponse> {
        let fetch = self.fetch().await;
        let waited = since.elapsed();
        assert!(
            (EARLIEST..=LATEST).contains(&waited),
            "a refetch after {waited:?}"
        );
        fetch
    }
}

fn accepted(generation: u64) -> Result<node_manager::SyncFirewallRulesResponse, Status> {
    Ok(node_manager::SyncFirewallRulesResponse {
        accepted_generation: Some(generation),
        ..Default::default()
    })
}

fn refused() -> Result<node_manager::SyncFirewallRulesResponse, Status> {
    Ok(node_manager::SyncFirewallRulesResponse {
        install_refused: "Error: Could not process rule: No such file or directory".into(),
        ..Default::default()
    })
}

/// Catches a refetch that syncs an assignment node-manager already accepted,
/// which runs its node-wide pass again if the last run had settled, and one
/// that drops a pending round's question or a changed assignment; a wake
/// still syncs everything.
#[tokio::test(start_paused = true)]
async fn a_refetch_syncs_only_what_node_manager_has_not_accepted() {
    let mut node = Node::refetching();
    let (a, sync_a) = assigned(1, "revision A");
    let (b, sync_b) = assigned(2, "revision B");

    node.fetch().await.send(Ok(a.clone())).unwrap();
    let (request, reply) = node.sync().await;
    assert_eq!(request, sync_a);
    reply.send(accepted(1)).unwrap();

    let since = Instant::now();
    node.refetch(since).await.send(Ok(a.clone())).unwrap();
    let since = Instant::now();
    node.refetch(since).await.send(Ok(b.clone())).unwrap();
    let (request, reply) = node.sync().await;
    assert_eq!(request, sync_b, "a moved assignment is delivered");
    reply.send(accepted(2)).unwrap();

    // A round about the accepted assignment is asked alone.
    let since = Instant::now();
    let mut b_asked = b.clone();
    b_asked.pending_round = Some(round(7, 2, Duration::ZERO));
    node.refetch(since).await.send(Ok(b_asked)).unwrap();
    let (request, reply) = node.sync().await;
    assert_eq!(request, asking(7, 2));
    reply.send(Ok(answered(7, 2))).unwrap();
    let (request, reply) = node.report().await;
    assert_eq!(request, reported(7, 2));
    reply
        .send(outcome(FirewallRulesReportOutcome::Accepted))
        .unwrap();

    node.fetched(b).await;
    let (request, reply) = node.sync().await;
    assert_eq!(request, sync_b, "a wake delivers even what was accepted");
    reply.send(accepted(2)).unwrap();
}

/// Catches a refused ruleset that a refetch never syncs again, or syncs
/// within the hour, a retry that skips the first refetch past it, and a wait
/// that grows from one retry to the next.
#[tokio::test(start_paused = true)]
async fn a_refused_ruleset_is_synced_again_by_the_first_refetch_an_hour_on() {
    let mut node = Node::refetching();
    let (a, sync_a) = assigned(2, "revision A");

    node.fetch().await.send(Ok(a.clone())).unwrap();
    let (request, reply) = node.sync().await;
    assert_eq!(request, sync_a);
    reply.send(refused()).unwrap();

    for _ in 0..2 {
        let refused_at = Instant::now();
        // Each refetch within the hour fetches and syncs nothing, so the next
        // hop is the next refetch's Fetch.
        loop {
            let since = Instant::now();
            let fetch = node.refetch(since).await;
            let at = refused_at.elapsed();
            fetch.send(Ok(a.clone())).unwrap();
            if at >= REFUSED_RETRY {
                assert!(at <= REFUSED_RETRY + LATEST, "retried {at:?} on");
                break;
            }
        }
        let (request, reply) = node.sync().await;
        assert_eq!(request, sync_a);
        reply.send(refused()).unwrap();
    }
}

/// Catches a refusal's pending round left unasked within the hour, and a
/// round too old to ask, or about another generation, that retries the trial
/// anyway.
#[tokio::test(start_paused = true)]
async fn only_a_round_about_the_refused_generation_brings_its_sync_forward() {
    let mut node = Node::refetching();
    let (a, sync_a) = assigned(2, "revision A");

    node.fetch().await.send(Ok(a.clone())).unwrap();
    let (_, reply) = node.sync().await;
    reply.send(refused()).unwrap();

    // Within the hour, a round about the refused generation is asked with
    // it, since node-manager answers it only alongside the delivery.
    let refused_at = Instant::now();
    let mut a_asked = a.clone();
    a_asked.pending_round = Some(round(8, 2, Duration::ZERO));
    node.refetch(refused_at).await.send(Ok(a_asked)).unwrap();
    let (request, reply) = node.sync().await;
    assert_eq!(
        request,
        node_manager::SyncFirewallRulesRequest {
            question: asking(8, 2).question,
            ..sync_a
        }
    );
    reply.send(refused()).unwrap();

    // A round left pending past its window isn't asked, and node-manager
    // answers one about an earlier generation, as an abort leaves, only after
    // the trial, with no observation: neither brings anything forward, so the
    // next hop is the next refetch's Fetch, not a Sync.
    let mut a_stale = a.clone();
    a_stale.pending_round = Some(round(9, 2, Duration::from_secs(3600)));
    let mut a_earlier = a;
    a_earlier.pending_round = Some(round(10, 1, Duration::ZERO));
    for fetched in [a_stale, a_earlier] {
        let since = Instant::now();
        node.refetch(since).await.send(Ok(fetched)).unwrap();
    }
    let since = Instant::now();
    node.refetch(since).await;
}

/// Catches a refetch that asks an accepted assignment's node-manager about a
/// round for an earlier generation, as an abort leaves pending: node-manager
/// answers it with no observation, which forgets the acceptance, so the next
/// refetch delivers in full and can run the node-wide pass again.
#[tokio::test(start_paused = true)]
async fn a_round_about_an_earlier_generation_is_not_asked_of_an_accepted_one() {
    let mut node = Node::refetching();
    let (b, sync_b) = assigned(2, "revision B");
    node.fetch().await.send(Ok(b.clone())).unwrap();
    let (request, reply) = node.sync().await;
    assert_eq!(request, sync_b);
    reply.send(accepted(2)).unwrap();

    let mut b_earlier = b.clone();
    b_earlier.pending_round = Some(round(7, 1, Duration::ZERO));
    let since = Instant::now();
    node.refetch(since).await.send(Ok(b_earlier)).unwrap();
    // Neither that refetch nor the next syncs: the acceptance stands.
    let since = Instant::now();
    node.refetch(since).await.send(Ok(b)).unwrap();
    let since = Instant::now();
    node.refetch(since).await;
}

/// Catches a refetch that keeps trusting an acceptance after node-manager
/// couldn't answer a question about it, as when it lost its record, and one
/// that forgets it after an answer.
#[tokio::test(start_paused = true)]
async fn a_question_node_manager_cannot_answer_forgets_the_acceptance() {
    let mut node = Node::refetching();
    let (a, sync_a) = assigned(1, "revision A");
    let asked = |round_id| {
        let mut asked = a.clone();
        asked.pending_round = Some(round(round_id, 1, Duration::ZERO));
        asked
    };

    node.fetch().await.send(Ok(a.clone())).unwrap();
    let (_, reply) = node.sync().await;
    reply.send(accepted(1)).unwrap();

    let since = Instant::now();
    node.refetch(since).await.send(Ok(asked(7))).unwrap();
    let (request, reply) = node.sync().await;
    assert_eq!(request, asking(7, 1));
    reply.send(Ok(answered(7, 1))).unwrap();
    let (_, reply) = node.report().await;
    reply
        .send(outcome(FirewallRulesReportOutcome::Accepted))
        .unwrap();
    let since = Instant::now();
    node.refetch(since).await.send(Ok(a.clone())).unwrap();

    let since = Instant::now();
    node.refetch(since).await.send(Ok(asked(8))).unwrap();
    let (request, reply) = node.sync().await;
    assert_eq!(request, asking(8, 1));
    let unanswered = node_manager::SyncFirewallRulesResponse {
        unanswered: "no firewall assignment is accepted".into(),
        ..Default::default()
    };
    reply.send(Ok(unanswered)).unwrap();
    let since = Instant::now();
    node.refetch(since).await.send(Ok(a)).unwrap();
    let (request, reply) = node.sync().await;
    assert_eq!(request, sync_a, "delivered in full");
    reply.send(accepted(1)).unwrap();
}

/// Catches a refetch whose Report still fails being retried before the next
/// refetch, or taken as final, and the next refetch delivering the accepted
/// assignment rather than asking the round alone again.
#[tokio::test(start_paused = true)]
async fn a_refetch_whose_report_fails_asks_its_round_alone_at_the_next() {
    let mut node = Node::refetching();
    let (a, _) = assigned(1, "revision A");
    let mut asked = a.clone();
    asked.pending_round = Some(round(7, 1, Duration::ZERO));
    let restarting = || Err(Status::unavailable("cluster API restarting"));

    node.fetch().await.send(Ok(a)).unwrap();
    let (_, reply) = node.sync().await;
    reply.send(accepted(1)).unwrap();

    let since = Instant::now();
    node.refetch(since).await.send(Ok(asked.clone())).unwrap();
    let (request, reply) = node.sync().await;
    assert_eq!(request, asking(7, 1));
    reply.send(Ok(answered(7, 1))).unwrap();
    fails_after_resends(&mut node, reported(7, 1), restarting).await;

    let failed_at = Instant::now();
    node.refetch(failed_at).await.send(Ok(asked)).unwrap();
    let (request, reply) = node.sync().await;
    assert_eq!(request, asking(7, 1), "asked alone again");
    reply.send(Ok(answered(7, 1))).unwrap();
    let (request, reply) = node.report().await;
    assert_eq!(request, reported(7, 1));
    reply
        .send(outcome(FirewallRulesReportOutcome::Accepted))
        .unwrap();
}

/// Catches an acceptance remembered across a Sync that never answered: the
/// timeout drops the call, and node-manager may have lost the record since.
#[tokio::test(start_paused = true)]
async fn a_sync_that_never_answers_forgets_the_acceptance() {
    let mut node = Node::refetching();
    let (a, sync_a) = assigned(1, "revision A");

    node.fetch().await.send(Ok(a.clone())).unwrap();
    let (_, reply) = node.sync().await;
    reply.send(accepted(1)).unwrap();

    node.fetched(a.clone()).await;
    let _never_answered = node.sync().await;
    // The retry finds nothing to sync, so the pass ends with no reply.
    node.fetch().await.send(Ok(nothing())).unwrap();

    let since = Instant::now();
    node.refetch(since).await.send(Ok(a)).unwrap();
    let (request, reply) = node.sync().await;
    assert_eq!(request, sync_a);
    reply.send(accepted(1)).unwrap();
}

/// Catches a refetch that starts during a pass's retry wait, so passes
/// overlap, and wakes during a refetch that are dropped or add more than one
/// pass.
#[tokio::test(start_paused = true)]
async fn a_refetch_never_overlaps_a_pass_and_a_wake_during_one_adds_one_pass() {
    let mut node = Node::refetching();
    let (a, sync_a) = assigned(1, "revision A");

    // The startup pass's retries run past a period without a refetch.
    let mut fetch = node.fetch().await;
    for delay in [1, 2, 4, 8, 16, 32, 60, 60].map(Duration::from_secs) {
        fetch
            .send(Err(Status::unavailable("cluster API down")))
            .unwrap();
        let failed_at = Instant::now();
        fetch = node.fetch().await;
        assert_eq!(failed_at.elapsed(), delay);
    }
    fetch.send(Ok(nothing())).unwrap();

    let since = Instant::now();
    let fetch = node.refetch(since).await;
    node.wake().await;
    node.wake().await;
    fetch.send(Ok(a.clone())).unwrap();
    let (request, reply) = node.sync().await;
    assert_eq!(request, sync_a);
    reply.send(accepted(1)).unwrap();

    let woken_at = Instant::now();
    node.fetch().await.send(Ok(a.clone())).unwrap();
    assert_eq!(woken_at.elapsed(), Duration::ZERO);
    let (request, reply) = node.sync().await;
    assert_eq!(request, sync_a, "the wake's pass delivers");
    reply.send(accepted(1)).unwrap();

    let since = Instant::now();
    node.refetch(since).await.send(Ok(a)).unwrap();
}

/// Catches a refetch whose unanswered hop is retried before the next refetch,
/// so an outage costs a worker more than one Fetch a period, refetches that
/// all wait exactly the period, so workers never drift apart, a failed Sync
/// remembered as answered, and a wake during the wait that doesn't end it or
/// doesn't deliver.
#[tokio::test(start_paused = true)]
async fn a_failed_refetch_waits_for_the_next_until_a_wake() {
    let mut node = Node::refetching();
    let (a, _) = assigned(1, "revision A");
    let (b, sync_b) = assigned(2, "revision B");
    let down = || Err(Status::unavailable("cluster API down"));
    node.fetch().await.send(Ok(a.clone())).unwrap();
    let (_, reply) = node.sync().await;
    reply.send(accepted(1)).unwrap();

    let mut waits = Vec::new();
    for _ in 0..3 {
        let since = Instant::now();
        let fetch = node.refetch(since).await;
        waits.push(since.elapsed());
        fetch.send(down()).unwrap();
    }
    assert!(waits.iter().any(|wait| *wait != PERIOD), "waits {waits:?}");
    // Answered unchanged, it ends with no Sync.
    let since = Instant::now();
    node.refetch(since).await.send(Ok(a)).unwrap();

    let since = Instant::now();
    node.refetch(since).await.send(Ok(b.clone())).unwrap();
    let (request, reply) = node.sync().await;
    assert_eq!(request, sync_b);
    reply
        .send(Err(Status::unavailable("node-manager restarting")))
        .unwrap();
    let since = Instant::now();
    node.refetch(since).await.send(Ok(b.clone())).unwrap();
    let (request, reply) = node.sync().await;
    assert_eq!(request, sync_b, "synced again by the next refetch");
    reply.send(accepted(2)).unwrap();

    let since = Instant::now();
    node.refetch(since).await.send(down()).unwrap();
    node.wake().await;
    let woken_at = Instant::now();
    node.fetch().await.send(Ok(b)).unwrap();
    assert_eq!(woken_at.elapsed(), Duration::ZERO);
    let (request, reply) = node.sync().await;
    assert_eq!(request, sync_b, "the pass delivers once woken");
    reply.send(accepted(2)).unwrap();
}

#[test]
fn the_refetch_period_reads_within_its_bounds() {
    let every = |secs| Refetch::Every(Duration::from_secs(secs));
    for (raw, read) in [
        (None, every(300)),
        (Some(""), every(300)),
        (Some(" 600 "), every(600)),
        (Some("0"), Refetch::Off),
        (Some("59"), every(60)),
        (Some("86401"), every(86_400)),
        (Some("18446744073709551615"), every(86_400)),
        (Some("18446744073709551616"), every(300)),
        (Some("-1"), every(300)),
        (Some("5m"), every(300)),
    ] {
        assert_eq!(Refetch::parse(raw), read, "{raw:?}");
    }
}
