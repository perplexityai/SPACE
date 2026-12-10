use std::num::NonZeroU32;

use pplx_space_cluster_trigger_queue::test_support::all_node_triggers;
use pplx_space_cluster_trigger_queue::{claim_triggers, complete_claim, enqueue_triggers};
use pplx_space_db_test_fixtures::{try_pg_test_db, try_pg_test_db_with_max_connections};
use pplx_space_firewall_rules_store::test_support::{
    StoredAssignment, StoredItem, issue_snapshot, lapse, make_checks_due, rollout, save_targets,
    set_phase, supersede, wait_for_lock_waiters,
};
use pplx_space_firewall_rules_store::{
    Acceptance, Census, Failure, PendingRound, RevisionId, SlotEvidence, SlotOutcome, Stamp,
    accept_report, list_rollouts, rollout_phase,
};
use pplx_space_node_status_store::test_support::{SnapshotSeed, upsert_snapshot};
use pplx_space_node_test_fixtures::insert_ready_worker_node;
use pplx_space_postgres_pool::Db;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use uuid::Uuid;

use super::*;

/// Bounds every wait on a tick or the loop.
const WAIT: Duration = Duration::from_secs(10);
const EPOCH: u64 = 7;
/// Fixture values only: no production pacing is approved.
const CONFIG: Config = Config {
    tick: Duration::from_secs(1),
    lease: Duration::from_secs(600),
    active_limit: 2,
    policy: CheckPolicy {
        first_check_in: Duration::from_secs(90),
        revisit_in: Duration::from_secs(150),
        attempt_deadline: Duration::from_secs(900),
        max_attempts: 3,
        proof_max_age: Duration::from_secs(600),
    },
    manager_epoch: EPOCH,
    offline_skip_after: None,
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
    assignments: Vec<StoredAssignment>,
    items: Vec<StoredItem>,
    /// Node, reasons and generation of each wakeup.
    triggers: Vec<(Uuid, Vec<String>, i64)>,
    observations: u64,
    /// Phase and revision of each rollout.
    rollouts: Vec<(String, Uuid)>,
    adopted: Option<Uuid>,
}

async fn snapshot(pool: &PgPool) -> TestResult<Snapshot> {
    let issue = issue_snapshot(pool).await?;
    Ok(Snapshot {
        assignments: issue.assignments,
        items: issue.items,
        triggers: all_node_triggers(pool)
            .await?
            .into_iter()
            .map(|trigger| {
                (
                    trigger.node_id.as_uuid(),
                    trigger.reasons,
                    trigger.generation,
                )
            })
            .collect(),
        observations: issue.observations,
        rollouts: list_rollouts(pool, false, None, NonZeroU32::MAX)
            .await?
            .rollouts
            .into_iter()
            .map(|rollout| {
                (
                    rollout_phase(rollout.phase).to_owned(),
                    rollout.to_revision_id.0,
                )
            })
            .collect(),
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
    Ok(tokio::time::timeout(WAIT, tick(pool, config, || None)).await??)
}

async fn tick_once(pool: &PgPool) -> TestResult<Vec<Handled>> {
    tick_with(pool, &CONFIG).await
}

/// The steps a tick took, in order.
fn steps(handled: &[Handled]) -> Vec<(NodeId, Step)> {
    handled
        .iter()
        .map(|done| (done.node, done.step.clone()))
        .collect()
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
/// tick. The match stops compiling when a variant is added: give it a row.
#[test]
fn every_step_ends_its_lease_as_the_table_says() {
    let _every = |step: Step| match step {
        Step::Check(
            Check::Asked(_)
            | Check::Waiting(Wait::Answer(_) | Wait::Settling { .. } | Wait::WakeHeld)
            | Check::Done { .. }
            | Check::Retried {
                unproven:
                    Unproven::RulesMismatch { .. }
                    | Unproven::InstallRefused { .. }
                    | Unproven::NoProof { .. }
                    | Unproven::CensusUnowned { .. }
                    | Unproven::WakeHeld,
                ..
            }
            | Check::Charged {
                unproven:
                    Unproven::RulesMismatch { .. }
                    | Unproven::InstallRefused { .. }
                    | Unproven::NoProof { .. }
                    | Unproven::CensusUnowned { .. }
                    | Unproven::WakeHeld,
                ..
            }
            | Check::Failed {
                unproven:
                    Unproven::RulesMismatch { .. }
                    | Unproven::InstallRefused { .. }
                    | Unproven::NoProof { .. }
                    | Unproven::CensusUnowned { .. }
                    | Unproven::WakeHeld,
                ..
            }
            | Check::NotDue
            | Check::Refused(
                OpenRefusal::NotATarget
                | OpenRefusal::NotChecking
                | OpenRefusal::LeaseLost
                | OpenRefusal::NotIssued
                | OpenRefusal::Superseded
                | OpenRefusal::EpochMismatch
                | OpenRefusal::Lapsed
                | OpenRefusal::LaterGeneration,
            ),
        )
        | Step::Issue(
            Issuance::Issued(_)
            | Issuance::AlreadyIssued(_)
            | Issuance::Refused(
                Refusal::CheckLease
                | Refusal::NotATarget
                | Refusal::NotIssuing
                | Refusal::LeaseLost
                | Refusal::CanaryChosen
                | Refusal::NodeUnavailable
                | Refusal::Lapsed,
            ),
        )
        | Step::Skipped
        | Step::CheckError
        | Step::IssueError => {}
    };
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
    let check = |check| Step::Check(check);
    let refused = |refusal| Step::Check(Check::Refused(refusal));
    let issue = |refusal| Step::Issue(Issuance::Refused(refusal));
    let table = [
        (check(Check::Asked(round)), Ending::Ended),
        (check(Check::Waiting(Wait::Answer(round))), Ending::Ended),
        (
            check(Check::Waiting(Wait::Settling { round: 1 })),
            Ending::Ended,
        ),
        (check(Check::Waiting(Wait::WakeHeld)), Ending::Ended),
        (
            check(Check::Done {
                round: 1,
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
    let judged = [
        Unproven::RulesMismatch { round: 1 },
        Unproven::InstallRefused {
            round: 1,
            slot_id: Some(0),
            error: String::new(),
        },
        Unproven::NoProof { round: 1 },
        Unproven::CensusUnowned { round: 1 },
        Unproven::WakeHeld,
    ]
    .into_iter()
    .flat_map(|unproven| {
        [
            check(Check::Retried {
                unproven: unproven.clone(),
                asked: round,
                attempts: 1,
            }),
            check(Check::Charged {
                unproven: unproven.clone(),
                attempts: 1,
            }),
            check(Check::Failed {
                unproven,
                attempts: 1,
            }),
        ]
    })
    .map(|step| (step, Ending::Ended));
    for (step, expected) in table.into_iter().chain(judged) {
        assert_eq!(ending(&step), expected, "{step:?}");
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
/// trigger, so a question would reset its backoff; a wakeup that resets
/// it, as one racing a missing row's insertion could; and a completion's
/// wakeup that leaves it held, which nothing would ask again. The store's
/// and the queue's tests cover the rest.
#[tokio::test(flavor = "current_thread")]
async fn only_a_completions_wakeup_revives_a_held_trigger() -> TestResult {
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
    let mut tx = db.pool.begin().await?;
    assert_eq!(RevivingWakeup.wake_all(&mut *tx, &[node]).await?, 1);
    tx.commit().await?;
    assert!(
        !held(&db.pool, node).await?,
        "a completion's wakeup left it held"
    );
    Ok(())
}

/// Catches a loop that reads the database with no config, even once, which
/// would make every deployment a firewall producer; one that never ticks, or
/// whose tick waits on a stuck report; and one that outlives its
/// shutdown token, which would keep issuing after leadership is lost.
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
        || None,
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

    // The lock, the loop's two and the polls.
    let Some(db) = try_pg_test_db_with_max_connections(4).await? else {
        return Ok(());
    };
    let (_, nodes) = targets(&db.pool, "canary", 1).await?;
    // The first tick runs at once; an hourly one means shutdown can't wait
    // for the next.
    let hourly = Config {
        tick: Duration::from_secs(3600),
        ..CONFIG
    };
    // The report reads the control row and a canary's tick doesn't, so a
    // tick that waits on the report never issues.
    let mut control = db.pool.begin().await?;
    sqlx::query(sql!(
        "LOCK TABLE firewall_rules_control IN ACCESS EXCLUSIVE MODE"
    ))
    .execute(&mut *control)
    .await?;
    let shutdown = CancellationToken::new();
    let on = tokio::spawn(run(
        Some(hourly),
        db.pool.clone(),
        || None,
        shutdown.clone(),
    ));
    let deadline = tokio::time::Instant::now() + WAIT;
    let issued = async || {
        sqlx::query_scalar::<_, bool>(sql!(
            "SELECT EXISTS (SELECT 1 FROM firewall_rules_node_assignments)"
        ))
        .fetch_one(&db.pool)
        .await
    };
    while !issued().await? {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the loop never issued to {}",
            nodes[0]
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    control.rollback().await?;
    shutdown.cancel();
    tokio::time::timeout(WAIT, on).await??;
    Ok(())
}

/// Lock the control row in an open transaction, so a tick that tries to
/// complete waits on it.
async fn hold_control(pool: &PgPool) -> TestResult<sqlx::Transaction<'static, sqlx::Postgres>> {
    let mut tx = pool.begin().await?;
    sqlx::query(sql!("SELECT 1 FROM firewall_rules_control FOR UPDATE"))
        .execute(&mut *tx)
        .await?;
    Ok(tx)
}

/// Catches a canary issued without its first-check delay, with its lease
/// kept or charged, or beside a second one; one never checked, checked
/// before it's due, or judged on another epoch than the config's; a proved
/// canary that isn't done; once promoted, a tick that takes the control lock
/// while a target is unproven; and a rollout not completed by the tick that
/// proves its last target.
#[tokio::test(flavor = "current_thread")]
async fn the_canary_is_proved_then_the_promoted_rollout_completes() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (rollout, nodes) = targets(&db.pool, "canary", 2).await?;
    let node = nodes[0];
    let stamp = match steps(&tick_once(&db.pool).await?).as_slice() {
        [(issued, Step::Issue(Issuance::Issued(stamp)))] if *issued == node => *stamp,
        other => panic!("the first tick didn't issue the canary: {other:?}"),
    };
    assert_eq!(
        stamp.next_check_at,
        Some(stamp.issued_at + CONFIG.policy.first_check_in)
    );
    let issued = snapshot(&db.pool).await?;
    assert_eq!(issued.assignments.len(), 1);
    for item in &issued.items {
        assert_eq!(
            (item.phase.as_str(), item.attempts, item.lease_token),
            ("pending", 0, None)
        );
    }
    assert_eq!(tick_once(&db.pool).await?, [], "not due");
    assert_eq!(snapshot(&db.pool).await?, issued);

    make_checks_due(&db.pool, rollout).await?;
    let question = asked(&tick_once(&db.pool).await?, node);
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

    set_phase(&db.pool, rollout, "rolling").await?;
    let control = hold_control(&db.pool).await?;
    let second = nodes[1];
    match steps(&tick_once(&db.pool).await?).as_slice() {
        [(issued, Step::Issue(Issuance::Issued(_)))] if *issued == second => {}
        other => panic!("the promoted rollout didn't issue its second target: {other:?}"),
    }
    control.rollback().await?;
    make_checks_due(&db.pool, rollout).await?;
    let question = asked(&tick_once(&db.pool).await?, second);
    answer(&db.pool, second, question, SlotOutcome::Verified).await?;
    make_checks_due(&db.pool, rollout).await?;
    let proved = tick_once(&db.pool).await?;
    assert!(
        matches!(
            steps(&proved).as_slice(),
            [(_, Step::Check(Check::Done { .. }))]
        ),
        "{proved:?}"
    );
    let completed = snapshot(&db.pool).await?;
    assert_eq!(completed.rollouts[0].0, "completed");
    assert_eq!(completed.adopted, Some(completed.rollouts[0].1));
    Ok(())
}

/// Catches a proved canary completed, or whose tick takes the control lock;
/// and, once promoted, a completion error that fails or aborts the tick
/// rather than leaving it for the next, a tick that leases nothing and doesn't
/// complete it, as after a restart, or a completion that writes a wakeup or
/// delivery state.
#[tokio::test(flavor = "current_thread")]
async fn a_proved_rollout_completes_on_the_next_tick_even_if_it_leases_nothing() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (rollout, nodes) = targets(&db.pool, "canary", 1).await?;
    let node = nodes[0];
    tick_once(&db.pool).await?;
    make_checks_due(&db.pool, rollout).await?;
    let question = asked(&tick_once(&db.pool).await?, node);
    answer(&db.pool, node, question, SlotOutcome::Verified).await?;
    make_checks_due(&db.pool, rollout).await?;
    let proved = tick_once(&db.pool).await?;
    assert!(
        matches!(
            steps(&proved).as_slice(),
            [(_, Step::Check(Check::Done { .. }))]
        ),
        "{proved:?}"
    );
    let control = hold_control(&db.pool).await?;
    for _ in 0..2 {
        assert_eq!(tick_once(&db.pool).await?, []);
    }
    control.rollback().await?;
    let done = snapshot(&db.pool).await?;
    assert_eq!(done.rollouts[0].0, "canary");

    set_phase(&db.pool, rollout, "rolling").await?;
    // Completion fails without the control row; the tick goes on.
    sqlx::query(sql!("DELETE FROM firewall_rules_control"))
        .execute(&db.pool)
        .await?;
    assert_eq!(tick_once(&db.pool).await?, []);
    let phase = sqlx::query_scalar::<_, String>(sql!(
        "SELECT phase FROM firewall_rules_rollouts WHERE id = $1"
    ))
    .bind(rollout)
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(phase, "rolling");
    sqlx::query(sql!(
        "INSERT INTO firewall_rules_control (singleton) VALUES (true)"
    ))
    .execute(&db.pool)
    .await?;
    assert_eq!(tick_once(&db.pool).await?, []);
    let completed = snapshot(&db.pool).await?;
    let revision = done.rollouts[0].1;
    assert_eq!(completed.rollouts, [("completed".to_owned(), revision)]);
    assert_eq!(completed.adopted, Some(revision));
    assert_eq!(
        (
            &completed.assignments,
            &completed.items,
            &completed.triggers,
            completed.observations
        ),
        (
            &done.assignments,
            &done.items,
            &done.triggers,
            done.observations
        )
    );
    Ok(())
}

/// Catches a tick that doesn't pass the cluster's live Node names through to
/// completion: a proved rollout whose other targets' nodes were gone before
/// the start completes only once the names are known and leave them out.
#[tokio::test(flavor = "current_thread")]
async fn a_tick_completes_past_a_dormant_target_by_the_live_node_names() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let (rollout, nodes) = targets(pool, "canary", 1).await?;
    let node = nodes[0];
    tick_once(pool).await?;
    make_checks_due(pool, rollout).await?;
    let question = asked(&tick_once(pool).await?, node);
    answer(pool, node, question, SlotOutcome::Verified).await?;
    make_checks_due(pool, rollout).await?;
    tick_once(pool).await?;
    // Two, past the offline budget and the floor, never published.
    let gone = [NodeId::new(), NodeId::new()];
    for node in gone {
        insert_ready_worker_node(pool, node).await?;
    }
    sqlx::query(sql!(
        "UPDATE nodes SET created_at = now() - interval '30 days' WHERE id = ANY($1)"
    ))
    .bind(&gone[..])
    .execute(pool)
    .await?;
    save_targets(pool, rollout, &gone).await?;
    set_phase(pool, rollout, "rolling").await?;
    let config = Config {
        offline_skip_after: Some(Duration::from_secs(600)),
        ..CONFIG
    };
    let live = HashSet::from([format!("ip-test-{node}")]);
    for live in [None, Some(HashSet::new()), Some(live)] {
        let completes = live.as_ref().is_some_and(|names| !names.is_empty());
        let handled = tokio::time::timeout(WAIT, tick(pool, &config, || live)).await??;
        assert_eq!(handled, []);
        let phase = sqlx::query_scalar::<_, String>(sql!(
            "SELECT phase FROM firewall_rules_rollouts WHERE id = $1"
        ))
        .bind(rollout)
        .fetch_one(pool)
        .await?;
        assert_eq!(phase == "completed", completes, "{phase}");
    }
    Ok(())
}

/// Catches more than `active_limit` issued at once, a lease kept after its
/// issuance, and a slot freed while its target awaits proof, which spreads an
/// unproven revision to every target.
#[tokio::test(flavor = "current_thread")]
async fn rolling_issues_within_the_limit_until_targets_prove() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (_, nodes) = targets(&db.pool, "rolling", 3).await?;
    let issued = |handled: Vec<Handled>| {
        handled
            .iter()
            .map(|done| match &done.step {
                Step::Issue(Issuance::Issued(_)) => done.node,
                other => panic!("{} wasn't issued: {other:?}", done.node),
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(issued(tick_once(&db.pool).await?), nodes[..2]);
    let after = snapshot(&db.pool).await?;
    assert!(after.items.iter().all(|item| item.lease_token.is_none()));
    assert_eq!(tick_once(&db.pool).await?, []);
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
        async move { tick(&pool, &CONFIG, || None).await }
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

/// Catches a check that asks through a trigger created held after the check
/// found no row: the wakeup leaves it held, and a committed round would wait
/// on a wakeup nobody queued.
#[tokio::test(flavor = "current_thread")]
async fn a_trigger_held_while_a_check_asks_is_waited_on() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(5).await? else {
        return Ok(());
    };
    let (rollout, nodes) = targets(&db.pool, "canary", 1).await?;
    let node = nodes[0];
    tick_once(&db.pool).await?;
    let claim = claim_triggers(&db.pool, 10).await?;
    complete_claim(&Db::from(db.pool.clone()), &claim.claim_token, &[node], &[]).await?;
    assert_eq!(snapshot(&db.pool).await?.triggers, [], "drained");
    make_checks_due(&db.pool, rollout).await?;
    // Uncommitted, so the check's `held` sees no row; its wakeup waits on it.
    let mut holder = db.pool.begin().await?;
    sqlx::query(sql!(
        "INSERT INTO node_reconcile_triggers (node_id, attempts) VALUES ($1, 1)"
    ))
    .bind(node)
    .execute(&mut *holder)
    .await?;
    let racing = tokio::spawn({
        let pool = db.pool.clone();
        async move { tick(&pool, &CONFIG, || None).await }
    });
    wait_for_lock_waiters(&db.pool, 1).await?;
    holder.commit().await?;
    assert_eq!(
        steps(&tokio::time::timeout(WAIT, racing).await???),
        [(node, Step::Check(Check::Waiting(Wait::WakeHeld)))]
    );
    assert_eq!(snapshot(&db.pool).await?.observations, 0);
    Ok(())
}

/// Catches a paused rollout that's redriven or leased; a lapsed claim of a
/// controller that died before issuing that's never taken back, or charged,
/// which at `max_attempts` fails a target never issued and holds the rest;
/// a target issued twice after one died after issuing; a lapsed check whose
/// handling started not failed at the config's `max_attempts`; and one it
/// never reached charged.
#[tokio::test(flavor = "current_thread")]
async fn after_a_controller_dies_mid_tick_the_next_one_finishes_its_work() -> TestResult {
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
            CONFIG.policy.first_check_in,
            &mut FirewallWakeup,
        )
        .await?;
        assert!(matches!(issuance, Issuance::Issued(_)), "{issuance:?}");
    }
    lapse(&db.pool, rollout, unissued).await?;

    set_phase(&db.pool, rollout, "paused").await?;
    let paused = snapshot(&db.pool).await?;
    assert_eq!(tick_with(&db.pool, &config).await?, [], "paused");
    assert_eq!(snapshot(&db.pool).await?, paused);

    set_phase(&db.pool, rollout, "rolling").await?;
    match steps(&tick_with(&db.pool, &config).await?).as_slice() {
        [(node, Step::Issue(Issuance::Issued(_)))] if *node == unissued => {}
        other => panic!("the lapsed claim wasn't issued: {other:?}"),
    }
    assert_eq!(tick_with(&db.pool, &config).await?, []);
    let after = snapshot(&db.pool).await?;
    let generations: Vec<_> = after
        .assignments
        .iter()
        .map(|a| (a.node_id, a.assignment_generation))
        .collect();
    assert_eq!(generations, [(unissued, 1), (issued, 1)]);
    assert!(after.items.iter().all(|item| item.lease_token.is_none()));
    assert_eq!(after.items[0].attempts, 0, "{unissued} kept a charge");

    // The dead controller's checks, lapsed on their first attempt: it died
    // handling the first, in lease order, before it reached the second.
    make_checks_due(&db.pool, rollout).await?;
    let leased = lease_targets(
        &mut *db.pool.acquire().await?,
        rollout,
        2,
        CONFIG.lease,
        LEASE_SCAN,
    )
    .await?;
    let order: Vec<_> = leased.iter().map(|target| target.node_id).collect();
    assert_eq!(order, [unissued, issued]);
    assert!(start_handling(&mut *db.pool.acquire().await?, &leased[0]).await?);
    for node in [unissued, issued] {
        lapse(&db.pool, rollout, node).await?;
    }
    // The unreached one is taken back uncharged, and checked again.
    match steps(&tick_with(&db.pool, &config).await?).as_slice() {
        [(node, Step::Check(Check::Asked(_)))] if *node == issued => {}
        other => panic!("the unreached check wasn't checked again: {other:?}"),
    }
    assert_eq!(
        schedule(&db.pool, unissued).await?,
        ("failed".to_owned(), 1, false, true)
    );
    assert_eq!(
        schedule(&db.pool, issued).await?,
        ("pending".to_owned(), 0, true, false)
    );
    Ok(())
}

/// Catches a hard-blocked check released into a hot loop, retried uncharged
/// or never failed, or failed without holding the first assignments leased
/// with it; and a check whose store call failed left to lapse, which charges
/// it.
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
        active_limit: 3,
        ..CONFIG
    };
    let (rollout, nodes) = targets(&db.pool, "rolling", 3).await?;
    let (blocked, waiting, unissued) = (nodes[0], nodes[1], nodes[2]);
    // Offline until its first assignment is leased with the failing check.
    set_reachable(&db.pool, unissued, false).await?;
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

    set_reachable(&db.pool, unissued, true).await?;
    make_checks_due(&db.pool, rollout).await?;
    let handled = steps(&tick_with(&db.pool, &config).await?);
    assert_eq!(
        handled.last(),
        Some(&(unissued, Step::Skipped)),
        "{handled:?}"
    );
    assert_eq!(
        schedule(&db.pool, blocked).await?,
        ("failed".to_owned(), 2, false, true)
    );
    assert_eq!(
        schedule(&db.pool, unissued).await?,
        ("pending".to_owned(), 0, false, false)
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
    Ok(())
}

/// The round a check asked or waits on, from either step.
fn pending_round(step: &Step) -> PendingRound {
    match step {
        Step::Check(Check::Asked(round) | Check::Waiting(Wait::Answer(round))) => *round,
        other => panic!("no round pending: {other:?}"),
    }
}

/// Catches a lapse that charges a check its tick never reached: a tick that
/// claims several checks and stops after handling the first leaves the rest
/// to lapse, and `max_attempts` such stops would fail a healthy target with
/// `LEASE_EXPIRED`, holding the failure gate and completion.
#[tokio::test(flavor = "current_thread")]
async fn a_check_a_stopped_tick_never_reached_is_taken_back_uncharged() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (rollout, nodes) = targets(&db.pool, "rolling", 2).await?;
    let (reached, unreached) = (nodes[0], nodes[1]);
    assert_eq!(tick_once(&db.pool).await?.len(), 2, "issued");
    for stop in 0..CONFIG.policy.max_attempts {
        make_checks_due(&db.pool, rollout).await?;
        {
            // The stopped tick: it claimed both, handled the first as a tick
            // does, and stopped before the second.
            let mut conn = db.pool.acquire().await?;
            let leased = lease_targets(&mut conn, rollout, 2, CONFIG.lease, LEASE_SCAN).await?;
            assert_eq!(
                leased.iter().map(|t| t.node_id).collect::<Vec<_>>(),
                [reached, unreached],
                "stop {stop}"
            );
            let checked = check_target(
                &mut conn,
                &leased[0],
                CONFIG.manager_epoch,
                &CONFIG.policy,
                &mut FirewallWakeup,
            )
            .await?;
            end(&mut conn, &leased[0], &Step::Check(checked), &CONFIG).await?;
        }
        lapse(&db.pool, rollout, unreached).await?;
        // The next tick redrives it and checks it; it waits on its node.
        let handled = steps(&tick_once(&db.pool).await?);
        assert_eq!(handled.len(), 1, "stop {stop}: {handled:?}");
        assert_eq!(handled[0].0, unreached, "stop {stop}");
        pending_round(&handled[0].1);
        let (phase, attempts, _, _) = schedule(&db.pool, unreached).await?;
        assert_eq!(
            (phase.as_str(), attempts),
            ("pending", 0),
            "stop {stop} charged the unreached check"
        );
    }
    // Both still prove, and the rollout completes.
    make_checks_due(&db.pool, rollout).await?;
    for (node, step) in steps(&tick_once(&db.pool).await?) {
        answer(&db.pool, node, pending_round(&step), SlotOutcome::Verified).await?;
    }
    make_checks_due(&db.pool, rollout).await?;
    let proved = steps(&tick_once(&db.pool).await?);
    assert!(
        proved
            .iter()
            .all(|(_, step)| matches!(step, Step::Check(Check::Done { .. }))),
        "{proved:?}"
    );
    assert_eq!(proved.len(), 2, "{proved:?}");
    assert_eq!(snapshot(&db.pool).await?.rollouts[0].0, "completed");
    Ok(())
}

/// Catches a check whose handling keeps stopping the controller, crash or
/// shutdown, taken back uncharged every time, which would retry it forever:
/// stamped, its lapses are charged, and it fails at `max_attempts` with
/// `LEASE_EXPIRED`, in canary as in rolling.
#[tokio::test(flavor = "current_thread")]
async fn a_check_whose_handling_keeps_stopping_the_tick_fails() -> TestResult {
    for phase in ["canary", "rolling"] {
        // The tick's, the lock holder's and the waiter count's.
        let Some(db) = try_pg_test_db_with_max_connections(4).await? else {
            return Ok(());
        };
        let (rollout, nodes) = targets(&db.pool, phase, 1).await?;
        let node = nodes[0];
        match steps(&tick_once(&db.pool).await?).as_slice() {
            [(issued, Step::Issue(Issuance::Issued(_)))] if *issued == node => {}
            other => panic!("{phase}: not issued: {other:?}"),
        }
        for stop in 0..CONFIG.policy.max_attempts {
            make_checks_due(&db.pool, rollout).await?;
            // Stops the check after its stamp: it waits on the assignment
            // row, and the tick is dropped there, as on shutdown.
            let mut holder = db.pool.begin().await?;
            sqlx::query(sql!(
                "SELECT 1 FROM firewall_rules_node_assignments WHERE node_id = $1 FOR UPDATE"
            ))
            .bind(node)
            .execute(&mut *holder)
            .await?;
            let ticking = tokio::spawn({
                let pool = db.pool.clone();
                async move { tick(&pool, &CONFIG, || None).await }
            });
            wait_for_lock_waiters(&db.pool, 1).await?;
            ticking.abort();
            assert!(ticking.await.is_err_and(|error| error.is_cancelled()));
            holder.rollback().await?;
            lapse(&db.pool, rollout, node).await?;
            let (item_phase, attempts, _, _) = schedule(&db.pool, node).await?;
            assert_eq!(
                (item_phase.as_str(), attempts),
                ("in_flight", i64::try_from(stop + 1)?),
                "{phase}: stop {stop}"
            );
        }
        assert_eq!(tick_once(&db.pool).await?, [], "{phase}");
        let failed: (String, i64, Option<String>) = sqlx::query_as(sql!(
            "SELECT phase, attempts, last_error FROM firewall_rules_rollout_items
             WHERE node_id = $1"
        ))
        .bind(node)
        .fetch_one(&db.pool)
        .await?;
        assert_eq!(
            failed,
            (
                "failed".to_owned(),
                i64::try_from(CONFIG.policy.max_attempts)?,
                Some(pplx_space_firewall_rules_store::LEASE_EXPIRED.to_owned())
            ),
            "{phase}"
        );
    }
    Ok(())
}
