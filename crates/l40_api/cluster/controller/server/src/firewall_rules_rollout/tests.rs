use pplx_space_cluster_trigger_queue::{claim_triggers, complete_claim, enqueue_triggers};
use pplx_space_db_test_fixtures::{
    insert_ready_worker_node, try_pg_test_db, try_pg_test_db_with_max_connections,
};
use pplx_space_firewall_rules_store::test_support::{
    hold_header, lapse, make_checks_due, rollout, save_targets, set_phase, supersede,
    wait_for_lock_waiters,
};
use pplx_space_firewall_rules_store::{
    Acceptance, Census, Failure, PendingRound, RevisionId, SlotEvidence, SlotOutcome, Stamp,
    accept_report,
};
use pplx_space_node_status_store::test_support::{SnapshotSeed, upsert_snapshot};
use pplx_space_postgres_pool::Db;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use time::OffsetDateTime;
use uuid::Uuid;

use super::*;

/// Bounds every wait on a tick or the loop.
const WAIT: Duration = Duration::from_secs(10);
const EPOCH: u64 = 7;
/// Fixture values only: no production pacing is approved.
const CONFIG: Config = Config {
    tick: Duration::from_secs(1),
    lease: Duration::from_secs(600),
    first_check_in: Duration::from_secs(90),
    active_limit: 2,
    policy: CheckPolicy {
        revisit_in: Duration::from_secs(150),
        attempt_deadline: Duration::from_secs(900),
        max_attempts: 3,
        proof_max_age: Duration::from_secs(600),
    },
    manager_epoch: EPOCH,
};

/// `count` registered, online nodes in node order, saved as the targets of
/// a new rollout in `phase`.
async fn targets(pool: &PgPool, phase: &str, count: usize) -> TestResult<(RolloutId, Vec<NodeId>)> {
    let mut nodes = Vec::new();
    for _ in 0..count {
        let node = NodeId::new();
        insert_ready_worker_node(pool, node).await?;
        upsert_snapshot(pool, node, SnapshotSeed::default()).await?;
        nodes.push(node);
    }
    nodes.sort_by_key(|node| node.as_uuid());
    let rollout = rollout(pool, phase).await?;
    save_targets(pool, rollout, &nodes).await?;
    Ok((rollout, nodes))
}

async fn set_reachable(pool: &PgPool, node: NodeId, reachable: bool) -> TestResult {
    let seed = SnapshotSeed {
        reachable,
        ..SnapshotSeed::default()
    };
    upsert_snapshot(pool, node, seed).await?;
    Ok(())
}

/// Everything a tick may write.
#[derive(Debug, PartialEq)]
struct Snapshot {
    /// Node, generation and revision of each assignment.
    assignments: Vec<(Uuid, i64, Uuid)>,
    items: Vec<Item>,
    /// Node, reasons and generation of each wakeup.
    triggers: Vec<(Uuid, Vec<String>, i64)>,
    observations: i64,
    /// Phase and revision of each rollout.
    rollouts: Vec<(String, Uuid)>,
    adopted: Option<Uuid>,
}

#[derive(Debug, PartialEq, sqlx::FromRow)]
struct Item {
    node_id: Uuid,
    phase: String,
    attempts: i64,
    lease_token: Option<Uuid>,
    lease_expires_at: Option<OffsetDateTime>,
    issued_assignment_generation: Option<i64>,
    issued_at: Option<OffsetDateTime>,
    next_check_at: Option<OffsetDateTime>,
}

async fn snapshot(pool: &PgPool) -> TestResult<Snapshot> {
    Ok(Snapshot {
        assignments: sqlx::query_as(sql!(
            "SELECT node_id, assignment_generation, revision_id
             FROM firewall_rules_node_assignments ORDER BY node_id"
        ))
        .fetch_all(pool)
        .await?,
        items: sqlx::query_as(sql!(
            "SELECT node_id, phase, attempts, lease_token, lease_expires_at,
                    issued_assignment_generation, issued_at, next_check_at
             FROM firewall_rules_rollout_items ORDER BY node_id"
        ))
        .fetch_all(pool)
        .await?,
        triggers: sqlx::query_as(sql!(
            "SELECT node_id, reasons::text[], generation
             FROM node_reconcile_triggers ORDER BY node_id"
        ))
        .fetch_all(pool)
        .await?,
        observations: sqlx::query_scalar(sql!(
            "SELECT count(*) FROM firewall_rules_node_observations"
        ))
        .fetch_one(pool)
        .await?,
        rollouts: sqlx::query_as(sql!(
            "SELECT phase, to_revision_id FROM firewall_rules_rollouts"
        ))
        .fetch_all(pool)
        .await?,
        adopted: pplx_space_firewall_rules_store::read_adopted(pool)
            .await?
            .map(|(id, _)| id.0),
    })
}

/// `node`'s item: phase, attempts, whether its check is in the future, and
/// whether it records an error.
async fn schedule(pool: &PgPool, node: NodeId) -> TestResult<(String, i64, bool, bool)> {
    Ok(sqlx::query_as(sql!(
        "SELECT phase, attempts, coalesce(next_check_at > clock_timestamp(), false),
                last_error IS NOT NULL
         FROM firewall_rules_rollout_items WHERE node_id = $1"
    ))
    .bind(node)
    .fetch_one(pool)
    .await?)
}

async fn tick_with(pool: &PgPool, config: &Config) -> TestResult<Vec<Handled>> {
    Ok(tokio::time::timeout(WAIT, tick(pool, config)).await??)
}

async fn tick_once(pool: &PgPool) -> TestResult<Vec<Handled>> {
    tick_with(pool, &CONFIG).await
}

/// The steps a tick took, in order.
fn steps(handled: &[Handled]) -> Vec<(NodeId, Step)> {
    handled.iter().map(|done| (done.node, done.step)).collect()
}

/// The round a tick asked of `node`.
fn asked(handled: &[Handled], node: NodeId) -> PendingRound {
    match steps(handled).as_slice() {
        [(asked, Step::Check(Check::Asked(round)))] if *asked == node => *round,
        other => panic!("{node} wasn't asked: {other:?}"),
    }
}

/// Accept `node`'s answer to `question`, its one slot `outcome`.
async fn answer(
    pool: &PgPool,
    node: NodeId,
    question: PendingRound,
    outcome: SlotOutcome,
) -> TestResult {
    let revision = snapshot(pool).await?.rollouts[0].1;
    let report = pplx_space_firewall_rules_store::Report::new(
        question.round,
        question.assignment_generation,
        RevisionId(revision),
        EPOCH,
        Census::Complete,
        vec![SlotEvidence {
            slot_id: 0,
            slot_generation: 1,
            outcome,
        }],
    )?;
    assert_eq!(
        accept_report(&Db::from(pool.clone()), node, &report).await?,
        Acceptance::Accepted
    );
    Ok(())
}

/// Catches an ending that leaks a lease (a lapse charges it), charges a
/// release, or releases a check that's still due, which re-leases it every
/// tick.
#[test]
fn every_step_ends_its_lease_as_the_table_says() {
    let round = PendingRound {
        round: 1,
        issued_at: jiff::Timestamp::UNIX_EPOCH,
        assignment_generation: 1,
    };
    let stamp = Stamp {
        assignment_generation: 1,
        issued_at: jiff::Timestamp::UNIX_EPOCH,
        next_check_at: None,
    };
    let unproven = Unproven::NoProof { round: 1 };
    let check = |check| Step::Check(check);
    let refused = |refusal| Step::Check(Check::Refused(refusal));
    let issue = |refusal| Step::Issue(Issuance::Refused(refusal));
    let table = [
        (check(Check::Asked(round)), Ending::Ended),
        (check(Check::Waiting(Wait::WakeHeld)), Ending::Ended),
        (
            check(Check::Done {
                round: 1,
                attempts: 1,
            }),
            Ending::Ended,
        ),
        (
            check(Check::Retried {
                unproven,
                asked: round,
                attempts: 1,
            }),
            Ending::Ended,
        ),
        (
            check(Check::Failed {
                unproven,
                attempts: 1,
            }),
            Ending::Ended,
        ),
        (check(Check::NotDue), Ending::Release),
        (refused(OpenRefusal::NotChecking), Ending::Release),
        (refused(OpenRefusal::LeaseLost), Ending::Leave),
        (refused(OpenRefusal::Lapsed), Ending::Leave),
        (refused(OpenRefusal::EpochMismatch), Ending::Wait),
        (Step::CheckError, Ending::Wait),
        (
            refused(OpenRefusal::Superseded),
            Ending::Charge(OpenRefusal::Superseded),
        ),
        (
            refused(OpenRefusal::LaterGeneration),
            Ending::Charge(OpenRefusal::LaterGeneration),
        ),
        (
            refused(OpenRefusal::NotIssued),
            Ending::Charge(OpenRefusal::NotIssued),
        ),
        (
            refused(OpenRefusal::NotATarget),
            Ending::Charge(OpenRefusal::NotATarget),
        ),
        (Step::Issue(Issuance::Issued(stamp)), Ending::Ended),
        (Step::Issue(Issuance::AlreadyIssued(stamp)), Ending::Release),
        (issue(Refusal::CheckLease), Ending::Release),
        (issue(Refusal::NotATarget), Ending::Release),
        (issue(Refusal::NotIssuing), Ending::Release),
        (issue(Refusal::LeaseLost), Ending::Release),
        (issue(Refusal::CanaryChosen), Ending::Release),
        (issue(Refusal::NodeUnavailable), Ending::Release),
        (issue(Refusal::Lapsed), Ending::Release),
        (Step::Skipped, Ending::Release),
        (Step::IssueError, Ending::Release),
    ];
    for (step, expected) in table {
        assert_eq!(ending(step), expected, "{step:?}");
    }
}

async fn held(pool: &PgPool, node: NodeId) -> TestResult<bool> {
    let mut tx = pool.begin().await?;
    let held = FirewallWakeup.held(&mut *tx, node).await?;
    tx.commit().await?;
    Ok(held)
}

/// Catches a wakeup queued with another reason, which the node wouldn't
/// read as a firewall change; a held check that misses a backing-off
/// trigger, so a question would reset its backoff; and a wakeup that resets
/// it, as one racing a missing row's insertion could. The store's and the
/// queue's tests cover the rest.
#[tokio::test(flavor = "current_thread")]
async fn the_wakeup_queues_firewall_rules_changed_and_leaves_a_held_trigger_alone() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node = NodeId::new();
    insert_ready_worker_node(&db.pool, node).await?;
    let mut tx = db.pool.begin().await?;
    assert_eq!(FirewallWakeup.wake(&mut *tx, node).await?, 1);
    tx.commit().await?;
    let [queued] = &pplx_space_cluster_trigger_queue::queued_triggers(&db.pool, &[node]).await?[..]
    else {
        return Err("expected one queued wakeup".into());
    };
    let reasons = queued.reasons.clone();
    assert_eq!(
        reasons,
        [ReconcileReason::FirewallRulesChanged.as_str().to_owned()]
    );
    assert!(!held(&db.pool, node).await?, "queued");
    let claim = claim_triggers(&db.pool, 10).await?;
    complete_claim(
        &Db::from(db.pool.clone()),
        &claim.claim_token,
        &[],
        &[(node, "failed".into())],
    )
    .await?;
    assert!(held(&db.pool, node).await?, "backing off");
    let mut tx = db.pool.begin().await?;
    assert_eq!(FirewallWakeup.wake(&mut *tx, node).await?, 1);
    tx.commit().await?;
    assert!(held(&db.pool, node).await?, "woken while backing off");
    Ok(())
}

/// Catches a loop that reads the database with no config, even once, which
/// would make every deployment a firewall producer; one that never ticks;
/// and one that outlives its shutdown token, which would keep issuing after
/// leadership is lost.
#[tokio::test(flavor = "current_thread")]
async fn the_loop_runs_only_when_configured_and_stops_on_shutdown() -> TestResult {
    // Any connection attempt reaches this listener's queue, whatever the
    // pool does after it. Paused, an hour of ticks passes at once.
    let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    listener.set_nonblocking(true)?;
    let options = PgConnectOptions::new()
        .host("127.0.0.1")
        .port(listener.local_addr()?.port());
    tokio::time::pause();
    let shutdown = CancellationToken::new();
    let off = tokio::spawn(run(
        None,
        PgPoolOptions::new().connect_lazy_with(options),
        shutdown.clone(),
    ));
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }
    tokio::time::advance(Duration::from_secs(3600)).await;
    tokio::task::yield_now().await;
    let accepted = listener.accept();
    assert!(
        accepted
            .as_ref()
            .is_err_and(|error| error.kind() == std::io::ErrorKind::WouldBlock),
        "an unconfigured loop connected: {accepted:?}"
    );
    shutdown.cancel();
    tokio::time::timeout(WAIT, off).await??;
    tokio::time::resume();

    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (_, nodes) = targets(&db.pool, "canary", 1).await?;
    // The first tick runs at once; an hourly one means shutdown can't wait
    // for the next.
    let hourly = Config {
        tick: Duration::from_secs(3600),
        ..CONFIG
    };
    let shutdown = CancellationToken::new();
    let on = tokio::spawn(run(Some(hourly), db.pool.clone(), shutdown.clone()));
    let deadline = tokio::time::Instant::now() + WAIT;
    while snapshot(&db.pool).await?.assignments.is_empty() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the loop never issued to {}",
            nodes[0]
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    shutdown.cancel();
    tokio::time::timeout(WAIT, on).await??;
    Ok(())
}

/// Catches a tick that issues more than one canary, keeps the lease, keeps
/// the attempt, moves the first check, advances the rollout or writes an
/// observation; and a later tick that, with the canary offline, checks it
/// or issues a second one.
#[tokio::test(flavor = "current_thread")]
async fn one_tick_issues_one_canary_and_later_ticks_leave_it_alone_offline() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (rollout, nodes) = targets(&db.pool, "canary", 2).await?;
    let (pinned, other) = (nodes[0], nodes[1]);

    let stamp = match steps(&tick_once(&db.pool).await?).as_slice() {
        [(node, Step::Issue(Issuance::Issued(stamp)))] if *node == pinned => *stamp,
        other => panic!("the first tick didn't issue the canary: {other:?}"),
    };
    assert_eq!(
        stamp.next_check_at,
        Some(stamp.issued_at + CONFIG.first_check_in)
    );
    let issued = snapshot(&db.pool).await?;
    let revision = issued.rollouts[0].1;
    assert_eq!(issued.assignments, [(pinned.as_uuid(), 1, revision)]);
    let (canary, unissued) = (&issued.items[0], &issued.items[1]);
    let first_check = canary
        .issued_at
        .map(|at| at + time::Duration::try_from(CONFIG.first_check_in).expect("a short delay"));
    assert_eq!(
        (canary.node_id, canary.phase.as_str(), canary.attempts),
        (pinned.as_uuid(), "pending", 0)
    );
    assert_eq!((canary.lease_token, canary.lease_expires_at), (None, None));
    assert_eq!(canary.issued_assignment_generation, Some(1));
    assert!(canary.issued_at.is_some());
    assert_eq!(canary.next_check_at, first_check);
    assert_eq!(
        *unissued,
        Item {
            node_id: other.as_uuid(),
            phase: "pending".to_owned(),
            attempts: 0,
            lease_token: None,
            lease_expires_at: None,
            issued_assignment_generation: None,
            issued_at: None,
            next_check_at: None,
        }
    );
    assert_eq!(
        issued.triggers,
        [(
            pinned.as_uuid(),
            vec!["firewall_rules_changed".to_owned()],
            0
        )]
    );
    assert_eq!(issued.observations, 0);
    assert_eq!(issued.rollouts, [("canary".to_owned(), revision)]);
    assert_eq!(issued.adopted, None);

    make_checks_due(&db.pool, rollout).await?;
    set_reachable(&db.pool, pinned, false).await?;
    let due = snapshot(&db.pool).await?;
    for _ in 0..3 {
        assert_eq!(tick_once(&db.pool).await?, []);
    }
    assert_eq!(snapshot(&db.pool).await?, due);
    Ok(())
}

/// Catches claims that don't serialize on the header: each tick would lease
/// a target, and issuance would refuse the second.
#[tokio::test(flavor = "current_thread")]
async fn racing_ticks_issue_one_canary() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(5).await? else {
        return Ok(());
    };
    let (rollout, _) = targets(&db.pool, "canary", 2).await?;
    let holder = hold_header(&Db::from(db.pool.clone()), rollout).await?;
    let ticks: Vec<_> = (0..2)
        .map(|_| {
            let pool = db.pool.clone();
            tokio::spawn(async move { tick(&pool, &CONFIG).await })
        })
        .collect();
    wait_for_lock_waiters(&db.pool, 2).await?;
    holder.commit().await?;
    let mut issued = 0;
    for racing in ticks {
        match steps(&tokio::time::timeout(WAIT, racing).await???).as_slice() {
            [(_, Step::Issue(Issuance::Issued(_)))] => issued += 1,
            [] => {}
            other => panic!("a racing tick returned {other:?}"),
        }
    }
    assert_eq!(issued, 1);
    let issued = snapshot(&db.pool).await?;
    assert_eq!((issued.assignments.len(), issued.triggers.len()), (1, 1));
    Ok(())
}

/// Catches a canary that's never checked, or checked before it's due; an
/// answer judged on another epoch than the config's; and a proved canary
/// that isn't done, or is checked again.
#[tokio::test(flavor = "current_thread")]
async fn the_canary_is_asked_waited_on_and_proved() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (rollout, nodes) = targets(&db.pool, "canary", 1).await?;
    let node = nodes[0];
    tick_once(&db.pool).await?;
    let issued = snapshot(&db.pool).await?;
    assert_eq!(tick_once(&db.pool).await?, [], "not due");
    assert_eq!(snapshot(&db.pool).await?, issued);

    make_checks_due(&db.pool, rollout).await?;
    let question = asked(&tick_once(&db.pool).await?, node);
    make_checks_due(&db.pool, rollout).await?;
    assert_eq!(
        steps(&tick_once(&db.pool).await?),
        [(node, Step::Check(Check::Waiting(Wait::Answer(question))))]
    );
    answer(&db.pool, node, question, SlotOutcome::Verified).await?;
    make_checks_due(&db.pool, rollout).await?;
    assert_eq!(
        steps(&tick_once(&db.pool).await?),
        [(
            node,
            Step::Check(Check::Done {
                round: question.round,
                attempts: 1
            })
        )]
    );
    make_checks_due(&db.pool, rollout).await?;
    assert_eq!(tick_once(&db.pool).await?, [], "done");
    Ok(())
}

/// Catches more than `active_limit` issued at once, a lease kept after its
/// issuance, a freed slot left unused while issued targets await proof, and
/// an offline node leased.
#[tokio::test(flavor = "current_thread")]
async fn rolling_issues_within_the_limit_and_reuses_freed_slots() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (_, nodes) = targets(&db.pool, "rolling", 4).await?;
    set_reachable(&db.pool, nodes[3], false).await?;
    let issued = |handled: Vec<Handled>| {
        handled
            .iter()
            .map(|done| match done.step {
                Step::Issue(Issuance::Issued(_)) => done.node,
                other => panic!("{} wasn't issued: {other:?}", done.node),
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(issued(tick_once(&db.pool).await?), nodes[..2]);
    let after = snapshot(&db.pool).await?;
    assert!(after.items.iter().all(|item| item.lease_token.is_none()));
    assert_eq!(issued(tick_once(&db.pool).await?), nodes[2..3]);
    assert_eq!(tick_once(&db.pool).await?, []);
    let assigned: Vec<_> = snapshot(&db.pool)
        .await?
        .assignments
        .iter()
        .map(|a| a.0)
        .collect();
    assert_eq!(
        assigned,
        nodes[..3]
            .iter()
            .map(|node| node.as_uuid())
            .collect::<Vec<_>>()
    );
    Ok(())
}

/// Catches a node that went offline while its issuance waited, charged by
/// leaving its lease to lapse instead of released: in canary, the lapsed
/// lease also holds the pin.
#[tokio::test(flavor = "current_thread")]
async fn a_node_gone_offline_during_issuance_is_released_uncharged() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(5).await? else {
        return Ok(());
    };
    let (_, nodes) = targets(&db.pool, "canary", 1).await?;
    let node = nodes[0];
    enqueue_triggers(&db.pool, [node], ReconcileReason::ManualNodeReconcile).await?;
    // Issuance's wakeup waits on the trigger row this holds.
    let mut holder = db.pool.begin().await?;
    assert!(!wakeup_held_tx(&mut *holder, node).await?);
    let racing = tokio::spawn({
        let pool = db.pool.clone();
        async move { tick(&pool, &CONFIG).await }
    });
    wait_for_lock_waiters(&db.pool, 1).await?;
    set_reachable(&db.pool, node, false).await?;
    holder.rollback().await?;
    assert_eq!(
        steps(&tokio::time::timeout(WAIT, racing).await???),
        [(node, Step::Issue(Issuance::Refused(Refusal::Lapsed)))]
    );
    assert_eq!(
        schedule(&db.pool, node).await?,
        ("pending".to_owned(), 0, false, false)
    );
    assert!(snapshot(&db.pool).await?.assignments.is_empty());
    Ok(())
}

/// Catches a paused rollout that's redriven or leased, a lapsed claim of a
/// controller that died before issuing that's never taken back, and a
/// target issued twice after one died after issuing.
#[tokio::test(flavor = "current_thread")]
async fn after_a_controller_dies_mid_tick_the_next_one_finishes_its_work() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (rollout, nodes) = targets(&db.pool, "rolling", 2).await?;
    let (unissued, issued) = (nodes[0], nodes[1]);
    {
        // The dead controller's connection: it issued one target and died
        // before the other.
        let mut conn = db.pool.acquire().await?;
        let leased = lease_targets(&mut conn, rollout, 2, CONFIG.lease, LEASE_SCAN).await?;
        assert_eq!(leased.len(), 2, "{leased:?}");
        let issuance = issue_and_release(
            &mut conn,
            &leased[1],
            CONFIG.first_check_in,
            &mut FirewallWakeup,
        )
        .await?;
        assert!(matches!(issuance, Issuance::Issued(_)), "{issuance:?}");
    }
    lapse(&db.pool, rollout, unissued).await?;

    set_phase(&db.pool, rollout, "paused").await?;
    let paused = snapshot(&db.pool).await?;
    assert_eq!(tick_once(&db.pool).await?, [], "paused");
    assert_eq!(snapshot(&db.pool).await?, paused);

    set_phase(&db.pool, rollout, "rolling").await?;
    match steps(&tick_once(&db.pool).await?).as_slice() {
        [(node, Step::Issue(Issuance::Issued(_)))] if *node == unissued => {}
        other => panic!("the lapsed claim wasn't issued: {other:?}"),
    }
    assert_eq!(tick_once(&db.pool).await?, []);
    let after = snapshot(&db.pool).await?;
    let generations: Vec<_> = after.assignments.iter().map(|a| (a.0, a.1)).collect();
    assert_eq!(
        generations,
        [(unissued.as_uuid(), 1), (issued.as_uuid(), 1)]
    );
    assert!(after.items.iter().all(|item| item.lease_token.is_none()));
    Ok(())
}

/// Catches a hard-blocked check released into a hot loop, retried uncharged
/// or never failed; an epoch mismatch charged; and a check whose store call
/// failed left to lapse, which charges it.
#[tokio::test(flavor = "current_thread")]
async fn blocked_checks_are_charged_until_they_fail_and_controller_faults_wait() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let config = Config {
        policy: CheckPolicy {
            max_attempts: 2,
            ..CONFIG.policy
        },
        ..CONFIG
    };
    let (rollout, nodes) = targets(&db.pool, "rolling", 2).await?;
    let (blocked, waiting) = (nodes[0], nodes[1]);
    tick_with(&db.pool, &config).await?;
    make_checks_due(&db.pool, rollout).await?;
    assert_eq!(tick_with(&db.pool, &config).await?.len(), 2, "asked");
    supersede(&db.pool, blocked).await?;

    make_checks_due(&db.pool, rollout).await?;
    let handled = steps(&tick_with(&db.pool, &config).await?);
    assert_eq!(
        handled[0],
        (
            blocked,
            Step::Check(Check::Refused(OpenRefusal::Superseded))
        )
    );
    assert_eq!(
        schedule(&db.pool, blocked).await?,
        ("pending".to_owned(), 1, true, true)
    );
    assert_eq!(tick_with(&db.pool, &config).await?, [], "a hot loop");

    make_checks_due(&db.pool, rollout).await?;
    let wrong_epoch = Config {
        manager_epoch: EPOCH + 1,
        ..config
    };
    assert_eq!(
        steps(&tick_with(&db.pool, &wrong_epoch).await?),
        [
            (
                blocked,
                Step::Check(Check::Refused(OpenRefusal::Superseded))
            ),
            (
                waiting,
                Step::Check(Check::Refused(OpenRefusal::EpochMismatch))
            ),
        ]
    );
    assert_eq!(
        schedule(&db.pool, blocked).await?,
        ("failed".to_owned(), 2, false, true)
    );
    assert_eq!(
        schedule(&db.pool, waiting).await?,
        ("pending".to_owned(), 0, true, false)
    );

    // `check_target` refuses this policy before it writes anything.
    make_checks_due(&db.pool, rollout).await?;
    let faulty = Config {
        policy: CheckPolicy {
            proof_max_age: Duration::from_secs(1),
            ..config.policy
        },
        ..config
    };
    assert_eq!(
        steps(&tick_with(&db.pool, &faulty).await?),
        [(waiting, Step::CheckError)]
    );
    assert_eq!(
        schedule(&db.pool, waiting).await?,
        ("pending".to_owned(), 0, true, false)
    );
    Ok(())
}

/// Catches the failure hold ignored: a first assignment issued in the tick
/// whose check failed, or in a later one while the item stays failed.
#[tokio::test(flavor = "current_thread")]
async fn a_failed_item_holds_new_first_assignments() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let config = Config {
        policy: CheckPolicy {
            max_attempts: 1,
            ..CONFIG.policy
        },
        ..CONFIG
    };
    let (rollout, nodes) = targets(&db.pool, "rolling", 2).await?;
    let (checked, held) = (nodes[0], nodes[1]);
    // Offline until its first assignment would be leased with the check.
    set_reachable(&db.pool, held, false).await?;
    tick_with(&db.pool, &config).await?;
    make_checks_due(&db.pool, rollout).await?;
    let question = asked(&tick_with(&db.pool, &config).await?, checked);
    answer(
        &db.pool,
        checked,
        question,
        SlotOutcome::Failed(Failure::RulesMismatch),
    )
    .await?;
    set_reachable(&db.pool, held, true).await?;

    make_checks_due(&db.pool, rollout).await?;
    match steps(&tick_with(&db.pool, &config).await?).as_slice() {
        [
            (first, Step::Check(Check::Failed { .. })),
            (second, Step::Skipped),
        ] if (*first, *second) == (checked, held) => {}
        other => panic!("the hold didn't take: {other:?}"),
    }
    assert_eq!(
        schedule(&db.pool, held).await?,
        ("pending".to_owned(), 0, false, false)
    );
    assert_eq!(tick_with(&db.pool, &config).await?, []);
    assert_eq!(snapshot(&db.pool).await?.assignments.len(), 1);
    Ok(())
}
