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

    /// The next hop, waiting up to `limit` rather than [`QUIET`].
    async fn next_within(&mut self, limit: Duration) -> Call {
        tokio::time::timeout(limit, self.calls.recv())
            .await
            .expect("a hop within the limit")
            .expect("delivery task alive")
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
/// which restarts its node-wide pass, and one that drops a pending round's
/// question or a changed assignment; a wake still syncs everything.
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
/// before its backoff is due, a backoff that doesn't double or isn't capped,
/// a retry that waits for a regular refetch rather than its own deadline, and
/// retries all exactly on their backoff.
#[tokio::test(start_paused = true)]
async fn a_refused_ruleset_is_synced_again_once_its_doubling_backoff_is_due() {
    // Regular refetches come at least 18 h apart, so any Fetch within the
    // backoff's range is the refusal's.
    let mut node = Node::delivering(Report::Send, Refetch::Every(REFETCH_CEILING));
    let (a, sync_a) = assigned(2, "revision A");

    node.fetch().await.send(Ok(a.clone())).unwrap();
    let (request, reply) = node.sync().await;
    assert_eq!(request, sync_a);
    reply.send(refused()).unwrap();

    let mut on_the_backoff = 0;
    for backoff in [300, 600, 1200, 2400, 3600, 3600].map(Duration::from_secs) {
        let refused_at = Instant::now();
        let Call::Fetch(fetch) = node.next_within(backoff * 2).await else {
            panic!("expected the refusal's Fetch");
        };
        let waited = refused_at.elapsed();
        assert!(
            (backoff * 4 / 5..=backoff * 6 / 5).contains(&waited),
            "retried {waited:?} into {backoff:?}"
        );
        on_the_backoff += usize::from(waited == backoff);
        fetch.send(Ok(a.clone())).unwrap();
        let (request, reply) = node.sync().await;
        assert_eq!(request, sync_a);
        reply.send(refused()).unwrap();
    }
    assert!(
        on_the_backoff < 6,
        "every retry came exactly on its backoff"
    );
}

/// Catches a refusal's pending round left unasked inside the backoff, and a
/// round too old to ask, or about another generation, that retries the trial
/// anyway.
#[tokio::test(start_paused = true)]
async fn only_a_round_about_the_refused_generation_brings_its_sync_forward() {
    let mut node = Node::refetching();
    let (a, sync_a) = assigned(2, "revision A");

    node.fetch().await.send(Ok(a.clone())).unwrap();
    let (_, reply) = node.sync().await;
    reply.send(refused()).unwrap();

    // Inside the backoff, a round about the refused generation is asked with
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

/// Catches a refusal deadline dropped because it passed between the Fetch
/// that found it not yet due and the next schedule, leaving the worker on the
/// refused ruleset for a whole period, and one never retired by a Fetch
/// answered after it, which would refetch at once forever.
#[tokio::test(start_paused = true)]
async fn a_refusal_stays_due_until_a_fetch_is_answered_after_it() {
    let hops = Remembering::new(());
    let refetch = Refetch::Every(REFETCH_CEILING);
    let due = Instant::now() + Duration::from_secs(300);
    *hops.last() = Some((
        Synced {
            node_id: NODE.to_owned(),
            generation: 2,
            revision_id: "revision A".to_owned(),
        },
        Answer::Refused {
            due,
            backoff: Duration::from_secs(300),
        },
    ));
    // A Fetch answered a second before the deadline, then scheduling after it.
    tokio::time::advance(Duration::from_secs(299)).await;
    *hops.fetched() = Some(Instant::now());
    tokio::time::advance(Duration::from_secs(2)).await;
    assert_eq!(hops.refused_due(), Some(due));
    assert_eq!(refetch.due(hops.refused_due()), Some(due), "due at once");

    *hops.fetched() = Some(Instant::now());
    assert_eq!(hops.refused_due(), None);
    let next = refetch.due(hops.refused_due()).unwrap();
    assert!(next >= Instant::now() + REFETCH_CEILING * 3 / 4);
}

/// Catches a Fetch that doesn't retire a refusal deadline it was answered
/// after, so a worker whose refused assignment went away refetches at once,
/// forever.
#[tokio::test(start_paused = true)]
async fn a_passed_refusal_is_retired_by_the_fetch_after_it() {
    let mut node = Node::refetching();
    let (a, _) = assigned(2, "revision A");
    node.fetch().await.send(Ok(a)).unwrap();
    let (_, reply) = node.sync().await;
    reply.send(refused()).unwrap();

    // The assignment is gone by the deadline, at most 360 s on, so no Sync
    // replaces the refusal.
    let refused_at = Instant::now();
    for fetches in 0.. {
        assert!(fetches < 20, "refetching at once after the refusal passed");
        let fetch = node.fetch().await;
        let past = refused_at.elapsed() > Duration::from_secs(360);
        fetch.send(Ok(nothing())).unwrap();
        if past {
            break;
        }
    }
    let since = Instant::now();
    node.refetch(since).await;
}

/// Catches a refetch that asks an accepted assignment's node-manager about a
/// round for an earlier generation, as an abort leaves pending: node-manager
/// answers it with no observation, which forgets the acceptance, so the next
/// refetch delivers in full and can restart the node-wide pass.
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

/// Catches a refetch whose Report still fails being taken as final, and its
/// retry delivering the accepted assignment rather than asking the round
/// alone again.
#[tokio::test(start_paused = true)]
async fn a_refetch_whose_report_fails_asks_its_round_alone_again() {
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

    let fetch = node.fetch().await;
    assert!(
        failed_at.elapsed() <= Duration::from_secs(2),
        "a retry, not the next refetch"
    );
    fetch.send(Ok(asked)).unwrap();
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

/// Catches a refetch's retries that run at a wake's cap through an outage, or
/// wait past the period, or all exactly the period, at its cap, that skip the
/// unchanged check once a Fetch is answered, and a wake during their wait that
/// doesn't end it or doesn't deliver.
#[tokio::test(start_paused = true)]
async fn a_refetch_retries_up_to_its_period_until_a_wake() {
    let mut node = Node::refetching();
    let (a, sync_a) = assigned(1, "revision A");
    node.fetch().await.send(Ok(a.clone())).unwrap();
    let (_, reply) = node.sync().await;
    reply.send(accepted(1)).unwrap();

    let since = Instant::now();
    let mut fetch = node.refetch(since).await;
    let mut waits = Vec::new();
    for _ in 0..20 {
        fetch
            .send(Err(Status::unavailable("cluster API down")))
            .unwrap();
        let failed_at = Instant::now();
        fetch = node.fetch().await;
        waits.push(failed_at.elapsed());
    }
    // 1 s doubling reaches the period by the eighth retry; from there each
    // waits within a fifth below it.
    let at_cap = &waits[7..];
    assert!(
        waits.iter().max() > Some(&FETCH_RETRY_MAX),
        "waits {waits:?}"
    );
    assert!(
        at_cap
            .iter()
            .all(|wait| (PERIOD * 4 / 5..=PERIOD).contains(wait)),
        "waits {waits:?}"
    );
    assert!(
        at_cap.iter().any(|wait| *wait < PERIOD),
        "every wait at the cap was exactly the period"
    );
    // Answered unchanged, it ends with no Sync.
    fetch.send(Ok(a.clone())).unwrap();

    let since = Instant::now();
    node.refetch(since)
        .await
        .send(Err(Status::unavailable("cluster API down")))
        .unwrap();
    node.wake().await;
    let woken_at = Instant::now();
    node.fetch().await.send(Ok(a)).unwrap();
    assert_eq!(woken_at.elapsed(), Duration::ZERO);
    let (request, reply) = node.sync().await;
    assert_eq!(request, sync_a, "the pass delivers once woken");
    reply.send(accepted(1)).unwrap();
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
