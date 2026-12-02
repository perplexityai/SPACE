//! `ReportFirewallRules` through the real auth layer, the round opener and
//! Fetch. A row snapshot is the whole observation row as JSON, so "unchanged"
//! includes `updated_at`, which any UPDATE moves.

use std::time::Duration;

use pplx_space_firewall_rules_store::test_support::wait_for_lock_waiters;
use pplx_space_firewall_rules_store::{REPORT_MAX_AGE, fetch_instructions};
use pplx_space_node_mgr_client::proto::{
    FirewallRulesCensus as Census, FirewallRulesCensusGap, FirewallRulesCensusGapKind as Gap,
    FirewallRulesOrphans, FirewallRulesSlotEvidence, FirewallRulesSlotOutcome as Slot,
    FirewallRulesSlotReason as Reason,
};

use super::*;
use crate::proto::{FirewallRulesReportOutcome as Outcome, ReportFirewallRulesRequest};

/// Bounds each wait on a spawned report, a spawned verb or a gate signal.
const WAIT: Duration = Duration::from_secs(10);
/// How long `lease` holds each target: longer than any test, so the
/// opener always finds it live.
const LEASE: Duration = Duration::from_secs(600);
/// When an issued target's first check falls due; no test here reaches a
/// check.
const FIRST_CHECK_IN: Duration = Duration::from_secs(90);

async fn report(
    client: &mut ClusterApiClient<Channel>,
    bearer: &str,
    request: ReportFirewallRulesRequest,
) -> TestResult<Result<Outcome, (Code, String)>> {
    let mut request = Request::new(request);
    request
        .metadata_mut()
        .insert("authorization", format!("Bearer {bearer}").parse()?);
    Ok(client
        .report_firewall_rules(request)
        .await
        .map(|response| response.into_inner().outcome())
        .map_err(|status| (status.code(), status.message().to_owned())))
}

fn slot(
    slot_id: u32,
    slot_generation: u64,
    outcome: Slot,
    reason: Reason,
) -> FirewallRulesSlotEvidence {
    FirewallRulesSlotEvidence {
        slot_id: Some(slot_id),
        slot_generation: Some(slot_generation),
        outcome: outcome.into(),
        reason: reason.into(),
    }
}

fn gap(kind: Gap, slot_id: Option<u32>) -> FirewallRulesCensusGap {
    FirewallRulesCensusGap {
        kind: kind.into(),
        slot_id,
    }
}

/// `request` with an incomplete census: slot 4's namespace is missing, the
/// host names no managed-namespace directory, and two namespaces are extra.
fn incomplete(mut request: ReportFirewallRulesRequest) -> ReportFirewallRulesRequest {
    request.census = Census::Incomplete.into();
    request.census_gaps = vec![gap(Gap::Missing, Some(4)), gap(Gap::Unowned, None)];
    request
        .slots
        .push(slot(4, 1, Slot::Unknown, Reason::NamespaceMissing));
    request.extra_namespaces = Some(2);
    request
}

/// A complete census in which leased slot 3 matched and idle slot 9 had the
/// wrong rules, counting no orphans, as an older node-ctl reports it.
fn answer(
    node: NodeId,
    round: u64,
    (generation, revision): (u64, Uuid),
    epoch: u64,
) -> ReportFirewallRulesRequest {
    ReportFirewallRulesRequest {
        node_id: node.to_string(),
        round: Some(round),
        assignment_generation: Some(generation),
        revision_id: revision.to_string(),
        manager_epoch: Some(epoch),
        census: Census::Complete.into(),
        census_gaps: Vec::new(),
        slots: vec![
            slot(9, 2, Slot::Failed, Reason::RulesMismatch),
            slot(3, 5, Slot::Verified, Reason::Unspecified),
        ],
        extra_namespaces: Some(0),
        orphans: None,
    }
}

/// `node`'s whole observation row, or `None` without one.
async fn row(conn: impl sqlx::PgExecutor<'_>, node: NodeId) -> TestResult<Option<String>> {
    Ok(sqlx::query_scalar::<_, String>(sql!(
        "SELECT row_to_json(o)::text FROM firewall_rules_node_observations o WHERE node_id = $1"
    ))
    .bind(node)
    .fetch_optional(conn)
    .await?)
}

/// `node`'s stored orphan count and its scan start in Unix milliseconds.
async fn orphans(pool: &sqlx::PgPool, node: NodeId) -> TestResult<(Option<i64>, Option<i64>)> {
    Ok(sqlx::query_as(sql!(
        "SELECT orphan_count,
                (extract(epoch FROM orphan_scan_started_at) * 1000)::bigint
         FROM firewall_rules_node_observations WHERE node_id = $1"
    ))
    .bind(node)
    .fetch_one(pool)
    .await?)
}

/// A node's assignment as its rollout's lease issued it.
struct Issued {
    target: LeasedTarget,
    /// The generation and revision issued.
    assigned: (u64, Uuid),
}

/// Issue each of `nodes` its first assignment from a new rolling rollout,
/// queuing its wakeup with `Wake`, and keep each lease in flight for the
/// opener.
async fn issue(pool: &sqlx::PgPool, nodes: &[NodeId]) -> TestResult<Vec<Issued>> {
    let rollout = rollout(pool, "rolling").await?;
    save_targets(pool, rollout, nodes).await?;
    issue_targets(pool, rollout, nodes.len(), &mut Wake).await
}

/// Lease `count` of `rollout`'s targets and issue each its first assignment
/// through `wakeup`.
async fn issue_targets(
    pool: &sqlx::PgPool,
    rollout: RolloutId,
    count: usize,
    wakeup: &mut impl Wakeup,
) -> TestResult<Vec<Issued>> {
    let mut conn = pool.acquire().await?;
    let mut issued = Vec::new();
    for target in lease(&mut conn, rollout, count).await? {
        let stamp = match issue_first_assignment(&mut conn, &target, FIRST_CHECK_IN, wakeup).await?
        {
            Issuance::Issued(stamp) => stamp,
            other => return Err(format!("{target:?} wasn't issued: {other:?}").into()),
        };
        let assignment = fetch_instructions(&mut *conn, target.node_id)
            .await?
            .assignment
            .ok_or("an issued node has no assignment")?;
        issued.push(Issued {
            target,
            assigned: (stamp.assignment_generation, assignment.revision_id.0),
        });
    }
    Ok(issued)
}

/// Lease `count` of `rollout`'s targets.
async fn lease(
    conn: &mut sqlx::PgConnection,
    rollout: RolloutId,
    count: usize,
) -> TestResult<Vec<LeasedTarget>> {
    let leased = lease_targets(
        conn,
        rollout,
        u64::try_from(count)?,
        LEASE,
        u32::try_from(count)?,
    )
    .await?;
    if leased.len() != count {
        return Err(format!("{} of {count} targets leased", leased.len()).into());
    }
    Ok(leased)
}

/// Ask `issued`'s node about its assignment under `epoch`, as the opener
/// does, returning the round.
async fn ask(pool: &sqlx::PgPool, issued: &Issued, epoch: u64) -> TestResult<u64> {
    let mut conn = pool.acquire().await?;
    match open_round(&mut conn, &issued.target, epoch, &mut Wake).await? {
        Opening::Opened(question) => Ok(question.round),
        other => Err(format!("no round was opened: {other:?}").into()),
    }
}

/// Make `node`'s pending round issued `age` before the database clock.
async fn age_round(conn: impl sqlx::PgExecutor<'_>, node: NodeId, age: Duration) -> TestResult {
    let aged = sqlx::query(sql!(
        "UPDATE firewall_rules_node_observations
         SET pending_round_issued_at = clock_timestamp() - make_interval(secs => $2)
         WHERE node_id = $1"
    ))
    .bind(node)
    .bind(age.as_secs_f64())
    .execute(conn)
    .await?
    .rows_affected();
    if aged != 1 {
        return Err(format!("node {node} has no observation row to age").into());
    }
    Ok(())
}

/// A wakeup that, inside its verb's transaction, says so and waits to be
/// released before queuing the node's wakeup: the verb holds its locks
/// meanwhile.
struct Gate {
    entered: Option<tokio::sync::oneshot::Sender<()>>,
    release: Option<tokio::sync::oneshot::Receiver<()>>,
}

impl Wakeup for Gate {
    async fn wake<C>(&mut self, tx: &mut C, node: NodeId) -> Result<u64, DbError>
    where
        for<'a> &'a mut C: Executor<'a>,
    {
        if let Some(entered) = self.entered.take() {
            let _ = entered.send(());
        }
        if let Some(release) = self.release.take() {
            let _ = release.await;
        }
        Wake.wake(tx, node).await
    }
}

/// A [`Gate`], the signal that its verb waits in it, and its release.
fn gate() -> (
    Gate,
    tokio::sync::oneshot::Receiver<()>,
    tokio::sync::oneshot::Sender<()>,
) {
    let (entered, waiting) = tokio::sync::oneshot::channel();
    let (release, released) = tokio::sync::oneshot::channel();
    let gate = Gate {
        entered: Some(entered),
        release: Some(released),
    };
    (gate, waiting, release)
}

/// One enrolled worker whose node-ctl may fetch and report, issued an
/// assignment by a rolling rollout that still leases it, or, as
/// [`enrolled`] returns it, not yet issued one.
struct Reporter<I = Issued> {
    harness: ReviewedClusterApi,
    token: String,
    node: NodeId,
    issued: I,
    pool: sqlx::PgPool,
    _db: TestDb,
}

impl Reporter<()> {
    /// Issue the worker its first assignment from a new rolling rollout.
    async fn issue(self) -> TestResult<Reporter> {
        let issued = issue(&self.pool, &[self.node]).await?.remove(0);
        Ok(Reporter {
            harness: self.harness,
            token: self.token,
            node: self.node,
            issued,
            pool: self.pool,
            _db: self._db,
        })
    }
}

/// An enrolled worker that no rollout has assigned yet.
async fn enrolled(max_connections: u32) -> TestResult<Option<Reporter<()>>> {
    let Some(ClusterFixture { mut service, db }) =
        cluster_fixture_with_max_connections(max_connections).await?
    else {
        return Ok(None);
    };
    let pool = db.pool.clone();
    let node = register(&pool, "worker", "ready", "192.0.2.10", "worker-a", "uid-a").await?;
    upsert_snapshot(&pool, node, SnapshotSeed::default()).await?;
    service.firewall_enrollment = Enrollment::EveryWorker;
    let token = projected_token("node-ctl-a");
    let reviews = vec![(token.clone(), node_ctl_on("worker-a", "uid-a"))];
    Ok(Some(Reporter {
        harness: serve_granting(service, reviews, true, true).await?,
        token,
        node,
        issued: (),
        pool,
        _db: db,
    }))
}

async fn reporter(max_connections: u32) -> TestResult<Option<Reporter>> {
    match enrolled(max_connections).await? {
        Some(enrolled) => Ok(Some(enrolled.issue().await?)),
        None => Ok(None),
    }
}

/// The stack end to end: the opener's round, fetched through Fetch, answered
/// with every slot outcome and census gap kind, is stored as reported with
/// the round's original issue time, and Fetch no longer offers it. Catches a
/// decoder that refuses unfavorable evidence, decodes a slot outcome or
/// reason as another's, or decodes two gap kinds as one; a swap of two
/// host-wide gap kinds stores the same sorted document, and is
/// `each_gap_kind_decodes_to_its_own_gap`'s. Also catches a write that stores
/// another time, leaves part of the pending tuple, or drops a census gap, the
/// extra namespace count or the slot order, and an acceptance that touches
/// the rollout item.
#[tokio::test(flavor = "current_thread")]
async fn report_answers_the_round_its_opener_opened() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let mut service = fixture.service;
    let pool = fixture.db.pool.clone();
    let pool = &pool;
    let a = register(pool, "worker", "ready", "192.0.2.10", "worker-a", "uid-a").await?;
    upsert_snapshot(pool, a, SnapshotSeed::default()).await?;
    service.firewall_enrollment = Enrollment::EveryWorker;
    let mut conn = pool.acquire().await?;
    let rollout = rollout(pool, "rolling").await?;
    save_targets(pool, rollout, &[a]).await?;
    let (target, _) = issue_one(&mut conn, rollout).await?;
    let Opening::Opened(question) = open_round(&mut conn, &target, 1, &mut Wake).await? else {
        panic!("no round was opened");
    };
    let token = projected_token("node-ctl-a");
    let reviews = vec![(token.clone(), node_ctl_on("worker-a", "uid-a"))];
    let mut harness = serve_granting(service, reviews, true, true).await?;
    let client = &mut harness.client;

    let fetched = fetch(client, Some(&token)).await?.expect("A fetches");
    let (assignment, pending) = (fetched.assignment.unwrap(), fetched.pending_round.unwrap());
    let generation = pending.assignment_generation.unwrap();
    let mut request = incomplete(answer(
        a,
        pending.round,
        (generation, assignment.revision_id.parse()?),
        1,
    ));
    request.census_gaps.extend([
        gap(Gap::InventoryFailed, None),
        gap(Gap::ListingFailed, None),
        gap(Gap::Unread, Some(6)),
        gap(Gap::Unread, Some(8)),
    ]);
    request.slots.extend([
        slot(1, 7, Slot::Applying, Reason::Unspecified),
        slot(5, 3, Slot::Unknown, Reason::Ineligible),
        slot(6, 4, Slot::Unknown, Reason::NamespaceUnreadable),
        slot(7, 6, Slot::Unknown, Reason::TableUnreadable),
        slot(8, 8, Slot::Unknown, Reason::Unconfirmed),
    ]);
    let item = || {
        sqlx::query_scalar::<_, String>(sql!(
            "SELECT row_to_json(i)::text FROM firewall_rules_rollout_items i
             WHERE rollout_id = $1 AND node_id = $2"
        ))
        .bind(rollout)
        .bind(a)
        .fetch_one(pool)
    };
    let item_before = item().await?;
    assert_eq!(
        report(client, &token, request).await?,
        Ok(Outcome::Accepted)
    );

    let (accepted_round, accepted_at, document, pending_left) = sqlx::query_as::<
        _,
        (
            Option<i64>,
            Option<time::OffsetDateTime>,
            Option<String>,
            bool,
        ),
    >(sql!(
        "SELECT accepted_round, accepted_round_issued_at, accepted_report::text,
                        pending_round IS NULL AND pending_round_issued_at IS NULL
                            AND pending_assignment_generation IS NULL
                 FROM firewall_rules_node_observations
                 WHERE node_id = $1"
    ))
    .bind(a)
    .fetch_one(pool)
    .await?;
    assert_eq!(accepted_round, Some(i64::try_from(question.round)?));
    assert_eq!(
        accepted_at,
        Some(time::OffsetDateTime::from_unix_timestamp_nanos(
            question.issued_at.as_nanosecond()
        )?)
    );
    assert!(pending_left, "acceptance left part of the pending round");
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&document.unwrap())?,
        serde_json::json!({
            "schema_version": 1,
            "round": question.round,
            "assignment_generation": generation,
            "revision_id": assignment.revision_id,
            "manager_epoch": 1,
            "census": "incomplete",
            "census_gaps": [
                {"gap": "inventory_failed"},
                {"gap": "unowned"},
                {"gap": "listing_failed"},
                {"gap": "missing", "slot_id": 4},
                {"gap": "unread", "slot_id": 6},
                {"gap": "unread", "slot_id": 8},
            ],
            "extra_namespaces": 2,
            "slots": [
                {"slot_id": 1, "slot_generation": 7, "outcome": "applying"},
                {"slot_id": 3, "slot_generation": 5, "outcome": "verified"},
                {"slot_id": 4, "slot_generation": 1, "outcome": "unknown", "reason": "namespace_missing"},
                {"slot_id": 5, "slot_generation": 3, "outcome": "unknown", "reason": "ineligible"},
                {"slot_id": 6, "slot_generation": 4, "outcome": "unknown", "reason": "namespace_unreadable"},
                {"slot_id": 7, "slot_generation": 6, "outcome": "unknown", "reason": "table_unreadable"},
                {"slot_id": 8, "slot_generation": 8, "outcome": "unknown", "reason": "unconfirmed"},
                {"slot_id": 9, "slot_generation": 2, "outcome": "failed", "reason": "rules_mismatch"},
            ],
        })
    );
    assert_eq!(item().await?, item_before);
    let after = fetch(client, Some(&token)).await?.expect("A fetches");
    assert_eq!(after.pending_round, None);
    assert_eq!(after.assignment, Some(assignment));
    Ok(())
}

/// Catches a handler that drops a report's orphan count on its way to the
/// store, or that refuses or keeps a count for a report without one.
#[tokio::test(flavor = "current_thread")]
async fn an_orphan_count_is_stored_and_one_left_out_reads_unknown() -> TestResult {
    let Some(mut r) = reporter(2).await? else {
        return Ok(());
    };
    let (pool, client) = (&r.pool, &mut r.harness.client);
    let at = 1_700_000_000_123;
    let round = ask(pool, &r.issued, 1).await?;
    let counted = ReportFirewallRulesRequest {
        orphans: Some(FirewallRulesOrphans {
            count: Some(4),
            scan_started_at_unix_ms: Some(at),
        }),
        ..answer(r.node, round, r.issued.assigned, 1)
    };
    assert_eq!(
        report(client, &r.token, counted).await?,
        Ok(Outcome::Accepted)
    );
    assert_eq!(orphans(pool, r.node).await?, (Some(4), Some(at)));

    let round = ask(pool, &r.issued, 1).await?;
    let uncounted = answer(r.node, round, r.issued.assigned, 1);
    assert_eq!(
        report(client, &r.token, uncounted).await?,
        Ok(Outcome::Accepted)
    );
    assert_eq!(orphans(pool, r.node).await?, (None, None));
    Ok(())
}

/// After a lost acknowledgement and a newer round, a replay of the accepted
/// report, even with its slots reordered, is a duplicate, and an altered one a
/// conflict; neither touches the newer round or the accepted one's evidence.
/// Catches duplicate detection by round alone or by raw text, a conflict that
/// compares the accepted round with the report's generation or epoch rather
/// than its round, a conflict that replaces evidence, and a late answer that
/// clears the newer round or refreshes the old one.
#[tokio::test(flavor = "current_thread")]
async fn replayed_reports_after_a_newer_round_write_nothing() -> TestResult {
    let Some(mut r) = reporter(2).await? else {
        return Ok(());
    };
    let (pool, client) = (&r.pool, &mut r.harness.client);
    // A later rollout's assignment, asked under epoch 3, so the accepted
    // round (1), its generation (2) and the epoch (3) differ.
    let next = next_rollout(pool, &r.issued.target).await?;
    let issued = issue_targets(pool, next, 1, &mut Wake).await?.remove(0);
    let round = ask(pool, &issued, 3).await?;
    let accepted = incomplete(answer(r.node, round, issued.assigned, 3));
    assert_eq!(
        report(client, &r.token, accepted.clone()).await?,
        Ok(Outcome::Accepted)
    );
    // The opener's next round, past the accepted one.
    ask(pool, &issued, 3).await?;
    let before = row(pool, r.node).await?;

    let mut reordered = accepted.clone();
    reordered.slots.reverse();
    reordered.census_gaps.reverse();
    let mut altered = accepted.clone();
    altered.slots[0] = slot(9, 2, Slot::Verified, Reason::Unspecified);
    for (request, expected) in [
        (accepted, Outcome::Duplicate),
        (reordered, Outcome::Duplicate),
        (altered, Outcome::Conflict),
    ] {
        assert_eq!(report(client, &r.token, request).await?, Ok(expected));
        assert_eq!(row(pool, r.node).await?, before, "{expected:?}");
    }
    Ok(())
}

/// A round bound to the node's first assignment: an answer naming another
/// revision at that generation isn't about the node's assignment, and once a
/// later rollout moved the assignment on, the first assignment's answer is
/// stale, as is one pairing the round's generation with the later revision,
/// and the later one's can't borrow its round. Catches acceptance that skips
/// the current-assignment check, its revision or its generation, or matches
/// the round to the current generation.
#[tokio::test(flavor = "current_thread")]
async fn answers_for_another_assignment_than_the_round_write_nothing() -> TestResult {
    let Some(mut r) = reporter(2).await? else {
        return Ok(());
    };
    let (pool, client) = (&r.pool, &mut r.harness.client);
    let other = insert_revision(pool, ORDERED).await?;
    let round = ask(pool, &r.issued, 1).await?;
    let before = row(pool, r.node).await?;
    let (generation, _) = r.issued.assigned;
    let other_revision = answer(r.node, round, (generation, other), 1);
    assert_eq!(
        report(client, &r.token, other_revision).await?,
        Ok(Outcome::Superseded)
    );
    assert_eq!(row(pool, r.node).await?, before);
    let next = next_rollout(pool, &r.issued.target).await?;
    let moved = issue_targets(pool, next, 1, &mut Wake)
        .await?
        .remove(0)
        .assigned;
    let before = row(pool, r.node).await?;
    for (asked, expected) in [
        (r.issued.assigned, Outcome::Superseded),
        // The round's generation with the later revision: only the
        // assignment's generation tells it apart.
        ((generation, moved.1), Outcome::Superseded),
        (moved, Outcome::GenerationMismatch),
    ] {
        let request = answer(r.node, round, asked, 1);
        assert_eq!(report(client, &r.token, request).await?, Ok(expected));
        assert_eq!(row(pool, r.node).await?, before, "{asked:?} {expected:?}");
    }
    Ok(())
}

/// Expired, wrong-epoch and unasked reports, unasked both before and after
/// the worker's first assignment, and a late answer to a round once the
/// opener asked a newer one, change nothing and create no row; a round just
/// inside the limit is accepted. Catches a missing epoch or freshness check,
/// freshness measured from `updated_at` or by another limit than the
/// opener's, a write keyed by the node or the generation rather than the
/// pending round, a report that creates the observation row, and a missing
/// assignment judged before the missing round.
#[tokio::test(flavor = "current_thread")]
async fn reports_outside_the_pending_round_write_nothing() -> TestResult {
    let Some(mut unassigned) = enrolled(2).await? else {
        return Ok(());
    };
    let (pool, client) = (&unassigned.pool, &mut unassigned.harness.client);
    let revision = insert_revision(pool, SSH).await?;
    let mut conn = pool.acquire().await?;
    let instructions = fetch_instructions(&mut *conn, unassigned.node).await?;
    drop(conn);
    assert_eq!(instructions.assignment, None);
    let unasked = answer(unassigned.node, 1, (1, revision), 1);
    assert_eq!(
        report(client, &unassigned.token, unasked).await?,
        Ok(Outcome::NotPending)
    );
    assert_eq!(row(pool, unassigned.node).await?, None);

    let mut r = unassigned.issue().await?;
    let (pool, client) = (&r.pool, &mut r.harness.client);
    let current = r.issued.assigned;
    let unasked = answer(r.node, 1, current, 1);
    assert_eq!(
        report(client, &r.token, unasked).await?,
        Ok(Outcome::NotPending)
    );
    assert_eq!(row(pool, r.node).await?, None);

    // Some steps age the pending round or have the opener replace it, as the
    // clock and the opener would; each then answers the first round or the
    // newer.
    let first = ask(pool, &r.issued, 1).await?;
    let mut newer = first;
    let inside = REPORT_MAX_AGE - Duration::from_secs(5);
    for (age, reask, answers_newer, epoch, expected) in [
        (Some(REPORT_MAX_AGE), false, false, 1, Outcome::Expired),
        // The opener replaces the expired round.
        (None, true, true, 2, Outcome::EpochMismatch),
        (None, false, false, 1, Outcome::NotPending),
        (Some(inside), false, true, 1, Outcome::Accepted),
    ] {
        if let Some(age) = age {
            age_round(pool, r.node, age).await?;
        }
        if reask {
            newer = ask(pool, &r.issued, 1).await?;
        }
        let round = if answers_newer { newer } else { first };
        let before = row(pool, r.node).await?;
        let request = answer(r.node, round, current, epoch);
        assert_eq!(report(client, &r.token, request).await?, Ok(expected));
        if expected != Outcome::Accepted {
            assert_eq!(row(pool, r.node).await?, before, "{expected:?}");
        }
    }
    Ok(())
}

/// A report waiting on the observation row holds the assignment it checked,
/// and judges freshness on a clock read after the wait: a round fresh at the
/// report's transaction start, `now()`, but expired when its lock is granted
/// is refused. A report waiting on a superseding assignment write sees the new
/// assignment. Catches `now()` for the clock, an unlocked assignment read, and
/// locking the observation before the assignment.
#[tokio::test(flavor = "current_thread")]
async fn reports_are_judged_after_their_lock_waits() -> TestResult {
    let Some(r) = reporter(5).await? else {
        return Ok(());
    };
    let pool = &r.pool;
    let spawn_report = |round| {
        let (mut client, token) = (r.harness.client.clone(), r.token.clone());
        let request = answer(r.node, round, r.issued.assigned, 1);
        tokio::spawn(async move { report(&mut client, &token, request).await.unwrap() })
    };

    let round = ask(pool, &r.issued, 1).await?;
    // Lock the observation row until the holder ends.
    let mut holder = pool.begin().await?;
    sqlx::query(sql!(
        "SELECT 1 FROM firewall_rules_node_observations WHERE node_id = $1 FOR UPDATE"
    ))
    .bind(r.node)
    .execute(&mut *holder)
    .await?;
    let waiting = spawn_report(round);
    wait_for_lock_waiters(pool, 1).await?;
    let mut probe = pool.begin().await?;
    let pinned = sqlx::query(sql!(
        "SELECT 1 FROM firewall_rules_node_assignments WHERE node_id = $1 FOR UPDATE NOWAIT"
    ))
    .bind(r.node)
    .execute(&mut *probe)
    .await
    .expect_err("the waiting report holds no assignment lock");
    assert_eq!(
        pinned.as_database_error().and_then(|error| error.code()),
        Some("55P03".into())
    );
    probe.rollback().await?;
    // The round expires now, after the waiting report's transaction began.
    age_round(&mut *holder, r.node, REPORT_MAX_AGE).await?;
    let before = row(&mut *holder, r.node).await?;
    holder.commit().await?;
    assert_eq!(
        tokio::time::timeout(WAIT, waiting).await??,
        Ok(Outcome::Expired)
    );
    assert_eq!(row(pool, r.node).await?, before);

    // A supersede uncommitted when the report starts: the next rollout's
    // issuance has written the node's new assignment and waits in its wakeup.
    // The opener replaces the expired round first.
    let round = ask(pool, &r.issued, 1).await?;
    let before = row(pool, r.node).await?;
    let next = next_rollout(pool, &r.issued.target).await?;
    let (mut gate, entered, release) = gate();
    let issuing = tokio::spawn({
        let pool = pool.clone();
        async move { issue_targets(&pool, next, 1, &mut gate).await }
    });
    tokio::time::timeout(WAIT, entered).await??;
    let waiting = spawn_report(round);
    wait_for_lock_waiters(pool, 1).await?;
    release.send(()).map_err(|()| "the issuance ended early")?;
    tokio::time::timeout(WAIT, issuing).await???;
    assert_eq!(
        tokio::time::timeout(WAIT, waiting).await??,
        Ok(Outcome::Superseded)
    );
    assert_eq!(row(pool, r.node).await?, before);
    Ok(())
}

/// An answer to an expired round, replaced by the opener's newer round while
/// the answer waits on the observation row the opener holds, is not pending
/// and leaves the opener's row as it committed it. Catches a round read
/// before the lock, a write keyed by the node rather than the pending round,
/// and a refusal that writes, even only `updated_at`.
#[tokio::test(flavor = "current_thread")]
async fn delayed_answers_leave_a_newer_round_pending() -> TestResult {
    let Some(r) = reporter(5).await? else {
        return Ok(());
    };
    let pool = &r.pool;
    let round = ask(pool, &r.issued, 1).await?;
    age_round(pool, r.node, REPORT_MAX_AGE).await?;
    let (mut gate, entered, release) = gate();
    let opening = tokio::spawn({
        let (pool, target) = (pool.clone(), r.issued.target.clone());
        async move {
            let mut conn = pool.acquire().await.map_err(DbError::from)?;
            open_round(&mut conn, &target, 1, &mut gate).await
        }
    });
    // The opener holds the observation row, its round not yet written.
    tokio::time::timeout(WAIT, entered).await??;
    // A holder queued on the row ahead of the answer reads the row the opener
    // commits, then keeps the answer waiting until it ends.
    let (read, replaced) = tokio::sync::oneshot::channel();
    let (end, ended) = tokio::sync::oneshot::channel::<()>();
    let holding = tokio::spawn({
        let (pool, node) = (pool.clone(), r.node);
        async move {
            let mut holder = pool.begin().await?;
            let replaced = sqlx::query_scalar::<_, String>(sql!(
                "SELECT row_to_json(o)::text FROM firewall_rules_node_observations o
                 WHERE node_id = $1
                 FOR UPDATE"
            ))
            .bind(node)
            .fetch_optional(&mut *holder)
            .await?;
            let _ = read.send(replaced);
            let _ = ended.await;
            holder.commit().await?;
            TestResult::Ok(())
        }
    });
    wait_for_lock_waiters(pool, 1).await?;
    let (mut client, token) = (r.harness.client.clone(), r.token.clone());
    let request = answer(r.node, round, r.issued.assigned, 1);
    let waiting = tokio::spawn(async move { report(&mut client, &token, request).await.unwrap() });
    wait_for_lock_waiters(pool, 2).await?;
    release.send(()).map_err(|()| "the opener ended early")?;
    let Opening::Opened(newer) = tokio::time::timeout(WAIT, opening).await??? else {
        return Err("the opener asked no newer round".into());
    };
    let replaced = tokio::time::timeout(WAIT, replaced).await??;
    end.send(()).map_err(|()| "the holder ended early")?;
    tokio::time::timeout(WAIT, holding).await???;
    assert_eq!(
        tokio::time::timeout(WAIT, waiting).await??,
        Ok(Outcome::NotPending)
    );
    let mut conn = pool.acquire().await?;
    let pending = fetch_instructions(&mut *conn, r.node).await?.pending_round;
    assert_eq!((row(pool, r.node).await?, pending), (replaced, Some(newer)));
    Ok(())
}

/// End `target`'s lease, finish its rollout and save its node as a later
/// rollout's target.
async fn next_rollout(pool: &sqlx::PgPool, target: &LeasedTarget) -> TestResult<RolloutId> {
    let release = Requeue::Release { error: None };
    if !requeue(pool, target, &release).await? {
        return Err(format!("{target:?} wasn't released").into());
    }
    set_phase(pool, target.rollout_id, "completed").await?;
    let next = rollout(pool, "rolling").await?;
    save_targets(pool, next, &[target.node_id]).await?;
    Ok(next)
}

/// Only a report-authorized node-ctl reporting for its own resolved, enrolled
/// worker writes: the fetch authority alone, missing claims naming the worker
/// at the peer address and a report naming worker B all write nothing, and
/// the report authority doesn't permit fetching. Catches report authorized by
/// the fetch authority, a row chosen by the request's node ID or the address,
/// and acceptance without enrollment. Fetch's tests cover the caller
/// resolution both RPCs share.
#[tokio::test(flavor = "current_thread")]
async fn report_writes_only_for_an_authorized_callers_own_worker() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let pool = fixture.db.pool.clone();
    let pool = &pool;
    let a = register(pool, "worker", "ready", "192.0.2.10", "worker-a", "uid-a").await?;
    // B at the peer address, so a fallback to it would be caught.
    let b = register(pool, "worker", "ready", "127.0.0.1", "worker-b", "uid-b").await?;
    let mut answers = Vec::new();
    for node in [a, b] {
        upsert_snapshot(pool, node, SnapshotSeed::default()).await?;
    }
    for issued in issue(pool, &[a, b]).await? {
        let round = ask(pool, &issued, 1).await?;
        answers.push(answer(issued.target.node_id, round, issued.assigned, 1));
    }
    answers.sort_by_key(|request| request.node_id != a.to_string());
    let [own, for_b] = <[_; 2]>::try_from(answers).map_err(|_| "two answers")?;
    let rows = async || -> TestResult<_> { Ok((row(pool, a).await?, row(pool, b).await?)) };
    let before = rows().await?;

    let enrolled = || {
        let mut service = fixture.service.clone();
        service.firewall_enrollment = Enrollment::EveryWorker;
        service
    };
    let node_ctl_a = projected_token("node-ctl-a");
    let no_claims = projected_token("no-claims");
    let reviews = vec![
        (node_ctl_a.clone(), node_ctl_on("worker-a", "uid-a")),
        (
            no_claims.clone(),
            service_account_status(AUDIENCE, NODE_CTL),
        ),
    ];
    let report_denied = Err((
        Code::PermissionDenied,
        "the caller may not report firewall rules".to_owned(),
    ));

    // The fetch authority alone fetches but doesn't report.
    let mut fetch_only = serve_granting(enrolled(), reviews.clone(), true, false).await?;
    let fetched = fetch(&mut fetch_only.client, Some(&node_ctl_a)).await?;
    assert_eq!(fetched.map(|fetched| fetched.node_id), Ok(a.to_string()));
    assert_eq!(
        report(&mut fetch_only.client, &node_ctl_a, own.clone()).await?,
        report_denied
    );

    let mut report_only = serve_granting(enrolled(), reviews.clone(), false, true).await?;
    let client = &mut report_only.client;
    assert_eq!(fetch(client, Some(&node_ctl_a)).await?, denied());
    for bearer in [&no_claims, &node_ctl_a] {
        assert_eq!(report(client, bearer, for_b.clone()).await?, report_denied);
    }
    assert_eq!(rows().await?, before);

    // The switch off enrolls no worker. Naming another worker is denied
    // before enrollment is consulted.
    let mut unenrolled = enrolled();
    unenrolled.firewall_enrollment = Enrollment::Unapproved;
    let mut harness = serve_granting(unenrolled, reviews, false, true).await?;
    let refused = &mut harness.client;
    assert_eq!(report(refused, &node_ctl_a, for_b).await?, report_denied);
    assert_eq!(
        report(refused, &node_ctl_a, own.clone()).await?,
        Err((
            Code::FailedPrecondition,
            format!(
                "firewall rules aren't enabled for node {a}: no enrollment predicate is approved"
            )
        ))
    );
    assert_eq!(rows().await?, before);

    // A's acceptance and its replay are A's alone.
    assert_eq!(
        report(client, &node_ctl_a, own.clone()).await?,
        Ok(Outcome::Accepted)
    );
    assert_eq!(
        report(client, &node_ctl_a, own).await?,
        Ok(Outcome::Duplicate)
    );
    assert_eq!(rows().await?.1, before.1);
    Ok(())
}

/// Each malformation of an otherwise acceptable report, whose epoch, slot
/// generations, extra-namespace count and first slot id are 0, whose round
/// and generation are 1, as the opener and issuance number from 1, and whose
/// census lists every gap kind, is INVALID_ARGUMENT and writes nothing, as
/// it is with the round and generation both 0; a round or a generation of 0,
/// or both, is refused as another round or generation and writes nothing;
/// and the report itself is accepted: 0 is a value, and an unset field never
/// reads as 0. Catches a round or generation of 0 judged before the report
/// is decoded, and a decoder that defaults an unset field or enum or refuses
/// a round or generation of 0, alone or together, accepts an unknown enum
/// value, a reason or gap slot that doesn't fit, a complete census with gaps
/// or extra namespaces, or a bare census standing in for evidence, and a
/// report the store refuses, here a duplicate slot, answered as anything but
/// INVALID_ARGUMENT. The store's own tests cover each of its refusals.
#[tokio::test(flavor = "current_thread")]
async fn malformed_reports_write_nothing() -> TestResult {
    let Some(mut r) = reporter(2).await? else {
        return Ok(());
    };
    let (pool, client) = (&r.pool, &mut r.harness.client);
    let round = ask(pool, &r.issued, 0).await?;
    let mut base = answer(r.node, round, r.issued.assigned, 0);
    base.census = Census::Incomplete.into();
    base.census_gaps = vec![
        gap(Gap::Missing, Some(0)),
        gap(Gap::Unowned, None),
        gap(Gap::Unread, Some(1)),
        gap(Gap::InventoryFailed, None),
        gap(Gap::ListingFailed, None),
    ];
    base.slots = vec![
        slot(0, 0, Slot::Unknown, Reason::NamespaceMissing),
        slot(1, 0, Slot::Unknown, Reason::Unconfirmed),
        slot(2, 0, Slot::Verified, Reason::Unspecified),
        slot(3, 0, Slot::Failed, Reason::RulesMismatch),
    ];
    let before = row(pool, r.node).await?;
    type Malform = fn(&mut ReportFirewallRulesRequest);
    let malformations: [(&str, Malform); 20] = [
        ("node_id unset", |q| q.node_id.clear()),
        ("round unset", |q| q.round = None),
        ("generation unset", |q| q.assignment_generation = None),
        ("epoch unset", |q| q.manager_epoch = None),
        ("revision not a UUID", |q| q.revision_id = "ssh".into()),
        ("extra_namespaces unset", |q| q.extra_namespaces = None),
        ("bare census", |q| {
            q.census = 0;
            q.census_gaps.clear();
            q.slots.clear();
        }),
        ("complete census with gaps", |q| {
            q.census = Census::Complete.into();
        }),
        ("complete census with extras", |q| {
            q.census = Census::Complete.into();
            q.census_gaps.clear();
            q.extra_namespaces = Some(1);
        }),
        ("unknown gap kind", |q| q.census_gaps[1].kind = 99),
        ("slot gap without its slot", |q| {
            q.census_gaps[0].slot_id = None;
        }),
        ("slot on a gap without one", |q| {
            q.census_gaps[1].slot_id = Some(0);
        }),
        ("slot_id unset", |q| q.slots[0].slot_id = None),
        ("slot generation unset", |q| {
            q.slots[0].slot_generation = None;
        }),
        ("slot outcome unset", |q| q.slots[2].outcome = 0),
        ("verified with a reason", |q| {
            q.slots[2].reason = Reason::RulesMismatch.into();
        }),
        ("failed without one", |q| q.slots[3].reason = 0),
        ("failed with an unknown's reason", |q| {
            q.slots[3].reason = Reason::TableUnreadable.into();
        }),
        ("duplicate slot", |q| q.slots[3].slot_id = Some(2)),
        ("node_id not a node", |q| q.node_id = "worker-a".into()),
    ];
    // Each malformation also of the report with round and generation 0,
    // which no round asks: malformed is judged before the round.
    let zeroed = ReportFirewallRulesRequest {
        round: Some(0),
        assignment_generation: Some(0),
        ..base.clone()
    };
    for (label, malform) in malformations {
        for (numbering, request) in [("asked", &base), ("round and generation 0", &zeroed)] {
            let mut request = request.clone();
            malform(&mut request);
            let outcome = report(client, &r.token, request).await?;
            assert_eq!(
                outcome.map_err(|(code, _)| code),
                Err(Code::InvalidArgument),
                "{label}, {numbering}"
            );
            assert_eq!(row(pool, r.node).await?, before, "{label}, {numbering}");
        }
    }
    // 0 is a value for the round and the generation too: each, and both, are
    // judged as another round or generation, not refused as malformed.
    for (label, request, expected) in [
        (
            "round 0",
            ReportFirewallRulesRequest {
                round: Some(0),
                ..base.clone()
            },
            Outcome::NotPending,
        ),
        (
            "generation 0",
            ReportFirewallRulesRequest {
                assignment_generation: Some(0),
                ..base.clone()
            },
            Outcome::GenerationMismatch,
        ),
        ("round and generation 0", zeroed, Outcome::NotPending),
    ] {
        assert_eq!(
            report(client, &r.token, request).await?,
            Ok(expected),
            "{label}"
        );
        assert_eq!(row(pool, r.node).await?, before, "{label}");
    }
    assert_eq!(report(client, &r.token, base).await?, Ok(Outcome::Accepted));
    Ok(())
}
