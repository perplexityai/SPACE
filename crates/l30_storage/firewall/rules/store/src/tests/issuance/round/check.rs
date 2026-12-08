//! Scheduling due checks against real Postgres, the real trigger queue and
//! the real report store, with the round tests' fixtures. Time passes by
//! moving stored times back on the database clock.

use pplx_space_cluster_trigger_queue::wakeup_held_tx;

use super::*;
use crate::check::{SETTLING_RECHECK_FIRST, SETTLING_RECHECK_MAX};
use crate::test_support::make_checks_due;

mod outcome;
mod promote;

/// Fixture values only: no production pacing is approved.
const POLICY: CheckPolicy = CheckPolicy {
    first_check_in: FIRST_CHECK_IN,
    revisit_in: Duration::from_secs(150),
    attempt_deadline: Duration::from_secs(900),
    max_attempts: MAX_ATTEMPTS,
    proof_max_age: Duration::from_secs(600),
};

const CROSSES_DEADLINE: Queue = Queue::CrossesDeadline(POLICY.attempt_deadline);

impl RecheckWakeup for Queue {
    async fn held<C>(&mut self, tx: &mut C, node: NodeId) -> Result<bool, DbError>
    where
        for<'a> &'a mut C: Executor<'a>,
    {
        let held = wakeup_held_tx(&mut *tx, node).await?;
        match *self {
            // Unheld, the wakeup lapses it after queueing.
            Self::ThenLapses if held => {
                sqlx::query(sql!(
                    "UPDATE firewall_rules_rollout_items
                     SET lease_expires_at = clock_timestamp()
                     WHERE node_id = $1 AND phase = 'in_flight'"
                ))
                .bind(node)
                .execute((&mut *tx).into_sqlx())
                .await?;
            }
            Self::CrossesDeadline(by) if held => {
                sqlx::query(AGE_ISSUE)
                    .bind(node)
                    .bind(by.as_secs_f64())
                    .execute((&mut *tx).into_sqlx())
                    .await?;
            }
            Self::HeldAdvancesClock(by) if held => {
                // Shadows pg_catalog's function until `tx` ends; the test
                // database is the test's own.
                for statement in [
                    sql!("CREATE SCHEMA IF NOT EXISTS later"),
                    sql!(
                        "CREATE OR REPLACE FUNCTION later.clock_timestamp()
                         RETURNS timestamptz LANGUAGE sql
                         AS $$ SELECT pg_catalog.clock_timestamp()
                                      + make_interval(secs => current_setting('later.secs')::float8) $$"
                    ),
                ] {
                    sqlx::query(statement)
                        .execute((&mut *tx).into_sqlx())
                        .await?;
                }
                sqlx::query(sql!(
                    "SELECT set_config('later.secs', $1, true),
                            set_config('search_path',
                                       'later, pg_catalog, ' || current_setting('search_path'),
                                       true)"
                ))
                .bind(by.as_secs_f64().to_string())
                .execute((&mut *tx).into_sqlx())
                .await?;
            }
            _ => {}
        }
        Ok(held)
    }
}

async fn check_with(
    pool: &PgPool,
    target: &LeasedTarget,
    epoch: u64,
    mut queue: Queue,
) -> Result<Check, sqlx::Error> {
    let mut conn = pool.acquire().await?;
    check_target(&mut conn, target, epoch, &POLICY, &mut queue)
        .await
        .map_err(sqlx::Error::from)
}

async fn checked(pool: &PgPool, target: &LeasedTarget) -> Result<Check, sqlx::Error> {
    check_queued(pool, target, Queue::Wake).await
}

async fn check_queued(
    pool: &PgPool,
    target: &LeasedTarget,
    queue: Queue,
) -> Result<Check, sqlx::Error> {
    check_with(pool, target, EPOCH, queue).await
}

fn spawn_check(
    pool: &PgPool,
    target: &LeasedTarget,
) -> tokio::task::JoinHandle<Result<Check, sqlx::Error>> {
    let (pool, target) = (pool.clone(), target.clone());
    tokio::spawn(async move { checked(&pool, &target).await })
}

/// Make `rollout`'s checks due and lease its one target.
async fn due(pool: &PgPool, rollout: RolloutId) -> TestResult<LeasedTarget> {
    make_checks_due(pool, rollout).await?;
    let mut leased = lease(pool, rollout, 1).await?;
    assert_eq!(leased.len(), 1, "{leased:?}");
    Ok(leased.remove(0))
}

/// Run `statement` on `node` with `age` in seconds, to move a stored time
/// back on the database clock.
async fn age(pool: &PgPool, statement: &'static str, node: NodeId, age: Duration) -> TestResult {
    sqlx::query(statement)
        .bind(node)
        .bind(age.as_secs_f64())
        .execute(pool)
        .await?;
    Ok(())
}

const AGE_ROUND: &str = sql!(
    "UPDATE firewall_rules_node_observations
     SET pending_round_issued_at = clock_timestamp() - make_interval(secs => $2)
     WHERE node_id = $1"
);
const AGE_ANSWER: &str = sql!(
    "UPDATE firewall_rules_node_observations
     SET accepted_round_issued_at = clock_timestamp() - make_interval(secs => $2)
     WHERE node_id = $1"
);

/// `question`'s answer for `node`, as its worker would report it.
async fn report(
    pool: &PgPool,
    rollout: RolloutId,
    question: PendingRound,
    census: Census,
    slots: &[SlotOutcome],
) -> TestResult<Report> {
    let slots = slots
        .iter()
        .zip(0..)
        .map(|(outcome, slot_id)| SlotEvidence {
            slot_id,
            slot_generation: 1,
            outcome: outcome.clone(),
        })
        .collect();
    Ok(Report::new(
        question.round,
        question.assignment_generation,
        RevisionId(revision_of(pool, rollout).await?),
        EPOCH,
        census,
        slots,
    )?)
}

async fn accepted(pool: &PgPool, node: NodeId, report: &Report) -> TestResult {
    assert_eq!(
        accept_report(&Db::from(pool.clone()), node, report).await?,
        Acceptance::Accepted
    );
    Ok(())
}

/// `node`'s item phase and attempts, and whether its check is in the future.
async fn schedule(
    pool: &PgPool,
    rollout: RolloutId,
    node: NodeId,
) -> TestResult<(String, i64, bool)> {
    Ok(sqlx::query_as(sql!(
        "SELECT phase, attempts, next_check_at > clock_timestamp()
         FROM firewall_rules_rollout_items WHERE rollout_id = $1 AND node_id = $2"
    ))
    .bind(rollout)
    .bind(node)
    .fetch_one(pool)
    .await?)
}

/// Waiting, as an ask or a wait ends a lease: pending, the attempt given back
/// and the check in the future.
fn waited() -> (String, i64, bool) {
    ("pending".to_owned(), 0, true)
}

/// Everything a check may write for `node`, its whole item row included.
async fn state(pool: &PgPool, rollout: RolloutId, node: NodeId) -> TestResult<(Effects, String)> {
    Ok((
        effects(pool, rollout, node).await?,
        row(pool, rollout, node).await?,
    ))
}

/// Catches an ask that issues again, binds another generation, wakes other than
/// once, keeps or charges the lease, or ends it lapsed. Also a lost reply or a
/// live round asked again or waited on with a charge, and a check before it's
/// due.
#[tokio::test(flavor = "current_thread")]
async fn a_saved_due_check_asks_once_then_waits() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let rollout = rollout(&db.pool, "canary").await?;
    let nodes = online_nodes(&db.pool, 1).await?;
    let node = nodes[0];
    save_targets(&db.pool, rollout, &nodes).await?;
    let stamp = {
        // The issuing controller's connection, gone before any check.
        let mut conn = db.pool.acquire().await?;
        let canary = lease_first_canary(&mut conn, LEASE, SCAN)
            .await?
            .expect("a canary");
        let issued =
            issue_canary_and_release(&mut conn, &canary, FIRST_CHECK_IN, &mut Queue::Wake).await?;
        let Issuance::Issued(stamp) = issued else {
            panic!("the canary wasn't issued: {issued:?}");
        };
        stamp
    };
    let issued = effects(&db.pool, rollout, node).await?;

    let target = due(&db.pool, rollout).await?;
    let before = state(&db.pool, rollout, node).await?;
    assert_eq!(
        check_queued(&db.pool, &target, Queue::LapsesAfterAsking(LEASE)).await?,
        Check::Refused(OpenRefusal::Lapsed)
    );
    assert_eq!(state(&db.pool, rollout, node).await?, before);
    let Check::Asked(question) = checked(&db.pool, &target).await? else {
        panic!("the due check didn't ask");
    };
    assert_eq!(
        (question.round, question.assignment_generation),
        (1, stamp.assignment_generation)
    );
    let asked = effects(&db.pool, rollout, node).await?;
    assert_eq!(asked.assignment, issued.assignment);
    let stamp_of = |effects: &Effects| effects.stamp.map(|stamp| (stamp.0, stamp.1));
    assert_eq!(stamp_of(&asked), stamp_of(&issued));
    let trigger = |effects: &Effects| effects.trigger.clone().map(|t| (t.0, t.1));
    let (reasons, generation) = trigger(&issued).expect("issuance queued a wakeup");
    assert_eq!(trigger(&asked), Some((reasons, generation + 1)));
    assert_eq!(schedule(&db.pool, rollout, node).await?, waited());
    assert!(lease(&db.pool, rollout, 1).await?.is_empty());

    // The reply was lost, and the check runs again on the same lease.
    assert_eq!(
        checked(&db.pool, &target).await?,
        Check::Refused(OpenRefusal::LeaseLost)
    );
    assert_eq!(effects(&db.pool, rollout, node).await?, asked);

    let target = due(&db.pool, rollout).await?;
    assert_eq!(
        checked(&db.pool, &target).await?,
        Check::Waiting(Wait::Answer(question))
    );
    let again = effects(&db.pool, rollout, node).await?;
    assert_eq!(
        (&again.assignment, &again.trigger, &again.observation),
        (&asked.assignment, &asked.trigger, &asked.observation)
    );
    assert_eq!(schedule(&db.pool, rollout, node).await?, waited());
    assert!(lease(&db.pool, rollout, 1).await?.is_empty());

    // Leased before it's due, as an older controller might hold it.
    let early = held(&db.pool, rollout, node).await?;
    let before = state(&db.pool, rollout, node).await?;
    assert_eq!(checked(&db.pool, &early).await?, Check::NotDue);
    assert_eq!(state(&db.pool, rollout, node).await?, before);
    Ok(())
}

/// Drives generation 12 from round 7 through Applying answers. Catches a
/// settling answer asked again off its doubling backoff from 10 s (the cap
/// included), or charged before the deadline; an ask or a wait due later than
/// its re-ask, or an ask due before it or `revisit_in`; a round asked before
/// the deadline paced by the 300 s window, or one asked past it paced by the
/// backoff; a settling item leased before it's due, or a wait that rewrites
/// the answer; and a new round numbered or bound wrongly or overwriting the
/// answer.
#[tokio::test(flavor = "current_thread")]
async fn a_settling_answer_is_asked_again_on_a_doubling_backoff() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let rollout = rollout(&db.pool, "rolling").await?;
    let nodes = online_nodes(&db.pool, 1).await?;
    let node = nodes[0];
    save_targets(&db.pool, rollout, &nodes).await?;
    // The previous assignment, and its unanswered round 6.
    assign(&db.pool, node, 11).await?;
    sqlx::query(sql!(
        "INSERT INTO firewall_rules_node_observations (
             node_id, manager_epoch, pending_round, pending_round_issued_at,
             pending_assignment_generation)
         VALUES ($1, 1, 6, now(), 11)"
    ))
    .bind(node)
    .execute(&db.pool)
    .await?;
    let target = lease(&db.pool, rollout, 1).await?.remove(0);
    assert_eq!(issued(&db.pool, &target).await?.assignment_generation, 12);
    assert!(requeue(&db.pool, &target, &RELEASE).await?);

    let target = due(&db.pool, rollout).await?;
    let Check::Asked(mut question) = checked(&db.pool, &target).await? else {
        panic!("the due check didn't ask");
    };
    assert_eq!((question.round, question.assignment_generation), (7, 12));
    let settling = [SlotOutcome::Verified, SlotOutcome::Applying];
    // `asked` is how long after the first check fell due each round was asked.
    let first = POLICY.first_check_in;
    let mut asked = Duration::ZERO;
    let kept = |o: Option<Observation>| {
        o.map(|o| {
            (
                o.accepted_round,
                o.accepted_round_issued_at,
                o.accepted_report,
            )
        })
    };
    for backoff in [10, 20, 40, 80, 160, 160].map(Duration::from_secs) {
        let round = question.round;
        let applying = report(&db.pool, rollout, question, Census::Complete, &settling).await?;
        accepted(&db.pool, node, &applying).await?;
        assert!(lease(&db.pool, rollout, 1).await?.is_empty(), "early tick");

        // As the ask scheduled it: due by the round's re-ask, or `revisit_in`
        // if sooner, and not a second before. The round was asked a little
        // after `asked`.
        let (asked_in, due_in) = asked_and_due(&db.pool, rollout, node).await?;
        let reask = (asked_in + SETTLING_RECHECK_FIRST)
            .saturating_sub(first)
            .clamp(SETTLING_RECHECK_FIRST, SETTLING_RECHECK_MAX);
        let second = Duration::from_secs(1);
        assert!(reask.abs_diff(backoff) < second, "{backoff:?}: {reask:?}");
        assert!(due_in <= reask, "{backoff:?}: {due_in:?} > {reask:?}");
        pass(&db.pool, node, reask.min(POLICY.revisit_in) - second).await?;
        assert!(lease(&db.pool, rollout, 1).await?.is_empty(), "{backoff:?}");
        pass(&db.pool, node, second).await?;
        let leased = lease(&db.pool, rollout, 1).await?;
        assert_eq!(nodes_of(&leased), [node], "{backoff:?}");
        assert!(requeue(&db.pool, &leased[0], &RELEASE).await?);

        let early = backoff - Duration::from_secs(1);
        age_answer(&db.pool, node, first + asked + early, early).await?;
        let answered = effects(&db.pool, rollout, node).await?.observation;
        let target = due(&db.pool, rollout).await?;
        assert_eq!(
            checked(&db.pool, &target).await?,
            Check::Waiting(Wait::Settling { round }),
            "{backoff:?}"
        );
        let observation = effects(&db.pool, rollout, node).await?.observation;
        assert_eq!(observation, answered, "{backoff:?}");
        assert_eq!(schedule(&db.pool, rollout, node).await?, waited());
        let due_in = next_check_in(&db.pool, rollout, node).await?;
        assert!(due_in <= Duration::from_secs(1), "{backoff:?}: {due_in:?}");

        age_answer(&db.pool, node, first + asked + backoff, backoff).await?;
        let answered = effects(&db.pool, rollout, node).await?.observation;
        let target = due(&db.pool, rollout).await?;
        let Check::Asked(again) = checked(&db.pool, &target).await? else {
            panic!("round {round} wasn't asked again at {backoff:?}");
        };
        assert_eq!((again.round, again.assignment_generation), (round + 1, 12));
        assert_eq!(schedule(&db.pool, rollout, node).await?, waited());
        let asked_again = effects(&db.pool, rollout, node).await?;
        assert_eq!(asked_again.assignment.map(|a| a.0), Some(12));
        assert_eq!(kept(asked_again.observation), kept(answered));
        question = again;
        asked += backoff;
    }

    // Asked just before the deadline, it keeps its backoff past it, then is
    // charged.
    let applying = report(&db.pool, rollout, question, Census::Complete, &settling).await?;
    accepted(&db.pool, node, &applying).await?;
    assert!(lease(&db.pool, rollout, 1).await?.is_empty(), "early tick");
    let before = POLICY.attempt_deadline - Duration::from_secs(1);
    let cap = SETTLING_RECHECK_MAX;
    let early = cap - Duration::from_secs(1);
    age_answer(&db.pool, node, before + early, early).await?;
    let answered = effects(&db.pool, rollout, node).await?.observation;
    let target = due(&db.pool, rollout).await?;
    let waiting = Check::Waiting(Wait::Settling {
        round: question.round,
    });
    assert_eq!(checked(&db.pool, &target).await?, waiting);
    assert_eq!(
        effects(&db.pool, rollout, node).await?.observation,
        answered
    );
    assert_eq!(schedule(&db.pool, rollout, node).await?, waited());
    age_answer(&db.pool, node, before + cap, cap).await?;
    let target = due(&db.pool, rollout).await?;
    let Check::Retried {
        unproven,
        asked: charged,
        attempts,
    } = checked(&db.pool, &target).await?
    else {
        panic!("the settling answer wasn't charged past the deadline");
    };
    let round = question.round;
    assert_eq!((unproven, attempts), (Unproven::NoProof { round }, 1));

    // Asked past the deadline, it waits out the report window.
    let applying = report(&db.pool, rollout, charged, Census::Complete, &settling).await?;
    accepted(&db.pool, node, &applying).await?;
    assert!(lease(&db.pool, rollout, 1).await?.is_empty(), "early tick");
    let after = POLICY.attempt_deadline + Duration::from_secs(1);
    let early = REPORT_MAX_AGE - Duration::from_secs(1);
    age_answer(&db.pool, node, after + early, early).await?;
    let answered = effects(&db.pool, rollout, node).await?.observation;
    let target = due(&db.pool, rollout).await?;
    let waiting = Check::Waiting(Wait::Settling {
        round: charged.round,
    });
    assert_eq!(checked(&db.pool, &target).await?, waiting);
    assert_eq!(
        effects(&db.pool, rollout, node).await?.observation,
        answered
    );
    assert_eq!(
        schedule(&db.pool, rollout, node).await?,
        ("pending".to_owned(), 1, true)
    );
    age_answer(&db.pool, node, after + REPORT_MAX_AGE, REPORT_MAX_AGE).await?;
    let target = due(&db.pool, rollout).await?;
    let Check::Retried {
        unproven, attempts, ..
    } = checked(&db.pool, &target).await?
    else {
        panic!("the settling answer wasn't charged at the report window");
    };
    let round = charged.round;
    assert_eq!((unproven, attempts), (Unproven::NoProof { round }, 2));
    Ok(())
}

/// Move `node`'s issuance and accepted round back by these ages on one clock
/// reading, so the round's distance from issuance is exact.
async fn age_answer(pool: &PgPool, node: NodeId, issued: Duration, answer: Duration) -> TestResult {
    sqlx::query(sql!(
        "WITH clock AS (SELECT clock_timestamp() AS reading),
              item AS (
                  UPDATE firewall_rules_rollout_items
                  SET issued_at = clock.reading - make_interval(secs => $2)
                  FROM clock
                  WHERE node_id = $1)
         UPDATE firewall_rules_node_observations
         SET accepted_round_issued_at = clock.reading - make_interval(secs => $3)
         FROM clock
         WHERE node_id = $1"
    ))
    .bind(node)
    .bind(issued.as_secs_f64())
    .bind(answer.as_secs_f64())
    .execute(pool)
    .await?;
    Ok(())
}

/// Pass `by` for `node`: move its issuance, check and accepted round back.
async fn pass(pool: &PgPool, node: NodeId, by: Duration) -> TestResult {
    sqlx::query(sql!(
        "WITH item AS (
                  UPDATE firewall_rules_rollout_items
                  SET issued_at = issued_at - make_interval(secs => $2),
                      next_check_at = next_check_at - make_interval(secs => $2)
                  WHERE node_id = $1)
         UPDATE firewall_rules_node_observations
         SET accepted_round_issued_at = accepted_round_issued_at - make_interval(secs => $2)
         WHERE node_id = $1"
    ))
    .bind(node)
    .bind(by.as_secs_f64())
    .execute(pool)
    .await?;
    Ok(())
}

/// How long after `node`'s issuance its accepted round was asked, and how
/// long after that its check falls due.
async fn asked_and_due(
    pool: &PgPool,
    rollout: RolloutId,
    node: NodeId,
) -> TestResult<(Duration, Duration)> {
    let (asked_in, due_in) = sqlx::query_as::<_, (f64, f64)>(sql!(
        "SELECT extract(epoch FROM o.accepted_round_issued_at - i.issued_at)::float8,
                extract(epoch FROM i.next_check_at - o.accepted_round_issued_at)::float8
         FROM firewall_rules_rollout_items i
         JOIN firewall_rules_node_observations o ON o.node_id = i.node_id
         WHERE i.rollout_id = $1 AND i.node_id = $2"
    ))
    .bind(rollout)
    .bind(node)
    .fetch_one(pool)
    .await?;
    Ok((
        Duration::try_from_secs_f64(asked_in)?,
        Duration::try_from_secs_f64(due_in)?,
    ))
}

/// How long until `node`'s check falls due.
async fn next_check_in(pool: &PgPool, rollout: RolloutId, node: NodeId) -> TestResult<Duration> {
    let secs = sqlx::query_scalar::<_, f64>(sql!(
        "SELECT extract(epoch FROM next_check_at - clock_timestamp())::float8
         FROM firewall_rules_rollout_items WHERE rollout_id = $1 AND node_id = $2"
    ))
    .bind(rollout)
    .bind(node)
    .fetch_one(pool)
    .await?;
    Ok(Duration::try_from_secs_f64(secs)?)
}

/// Catches a check before it's due, a first question refused past the deadline,
/// and a deadline judged only before the wakeup or from the round. Also a
/// timeout charged other than once per expired round, or woken twice.
#[tokio::test(flavor = "current_thread")]
async fn an_unanswered_round_is_asked_again_until_the_attempt_deadline() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (rollout, target, _) = issued_target(&db.pool, "rolling").await?;
    let node = target.node_id;
    // Still under the issuing lease, before the first check is due.
    let issued = state(&db.pool, rollout, node).await?;
    assert_eq!(checked(&db.pool, &target).await?, Check::NotDue);
    assert_eq!(state(&db.pool, rollout, node).await?, issued);
    assert!(requeue(&db.pool, &target, &RELEASE).await?);

    age(&db.pool, AGE_ISSUE, node, POLICY.attempt_deadline * 2).await?;
    let target = due(&db.pool, rollout).await?;
    let Check::Asked(first) = checked(&db.pool, &target).await? else {
        panic!("the first question wasn't asked");
    };

    for round in [first.round, first.round + 1] {
        age(&db.pool, AGE_ROUND, node, REPORT_MAX_AGE).await?;
        let target = due(&db.pool, rollout).await?;
        let Check::Retried {
            unproven,
            asked,
            attempts,
        } = checked(&db.pool, &target).await?
        else {
            panic!("expired round {round} wasn't charged");
        };
        assert_eq!(
            (unproven, asked.round, attempts),
            (Unproven::NoProof { round }, round + 1, target.attempts)
        );
        // Charged once for each expired round, kept through the next lease.
        assert_eq!(attempts, round - first.round + 1);
    }

    // Past the deadline while the wakeup waits, the savepoint drops that
    // wakeup, so the charge's own is the only one.
    age(&db.pool, AGE_ROUND, node, REPORT_MAX_AGE).await?;
    age(&db.pool, AGE_ISSUE, node, POLICY.attempt_deadline / 2).await?;
    let target = due(&db.pool, rollout).await?;
    let generation = |effects: Effects| effects.trigger.map(|t| t.1);
    let woken = generation(effects(&db.pool, rollout, node).await?);
    let Check::Retried {
        unproven, asked, ..
    } = check_queued(&db.pool, &target, CROSSES_DEADLINE).await?
    else {
        panic!("the round expired past the deadline wasn't charged");
    };
    let round = first.round + 2;
    assert_eq!(
        (unproven, asked.round),
        (Unproven::NoProof { round }, round + 1)
    );
    assert_eq!(
        generation(effects(&db.pool, rollout, node).await?),
        woken.map(|g| g + 1)
    );
    Ok(())
}

/// Catches a held check that wakes the trigger, opens an unwakeable round,
/// charges before the deadline, rescans or keeps the observation row it
/// created. Also a held wait on a lapsed lease, a held re-ask past the
/// deadline left uncharged or asked, a held last lease failed early or kept
/// past the deadline, and a live round's repeat that touches the trigger.
#[tokio::test(flavor = "current_thread")]
async fn a_held_wakeup_is_waited_on_and_left_as_it_is() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (rollout, target, _) = issued_target(&db.pool, "rolling").await?;
    let node = target.node_id;
    assert!(requeue(&db.pool, &target, &RELEASE).await?);
    enqueue_triggers(&db.pool, [node], ReconcileReason::NodeUpdated).await?;
    let trigger = || async {
        sqlx::query_scalar::<_, String>(sql!(
            "SELECT to_jsonb(t)::text FROM node_reconcile_triggers t WHERE node_id = $1"
        ))
        .bind(node)
        .fetch_optional(&db.pool)
        .await
    };
    let held = [
        sql!(
            "UPDATE node_reconcile_triggers
             SET attempts = 3, last_error = 'unreachable',
                 next_attempt_at = now() + interval '30 seconds'
             WHERE node_id = $1"
        ),
        sql!(
            "UPDATE node_reconcile_triggers
             SET next_attempt_at = now() - interval '1 second' WHERE node_id = $1"
        ),
        sql!(
            "UPDATE node_reconcile_triggers
             SET claim_token = 'claim', claim_generation = generation, claimed_at = now()
             WHERE node_id = $1"
        ),
        sql!(
            "UPDATE node_reconcile_triggers
             SET claim_token = '', claim_generation = 0, claimed_at = NULL, attempts = 16,
                 dead_at = now(), dead_reason = 'unreachable'
             WHERE node_id = $1"
        ),
    ];
    for hold in held {
        sqlx::query(hold).bind(node).execute(&db.pool).await?;
        let before = trigger().await?;
        // Before the deadline, a first question waits.
        for epoch in [EPOCH, EPOCH + 1] {
            let target = due(&db.pool, rollout).await?;
            assert_eq!(
                check_with(&db.pool, &target, epoch, Queue::Wake).await?,
                Check::Waiting(Wait::WakeHeld),
                "{hold}"
            );
            assert_eq!(trigger().await?, before, "{hold}");
            let observation = effects(&db.pool, rollout, node).await?.observation;
            assert_eq!(observation, None, "{hold}");
            assert_eq!(schedule(&db.pool, rollout, node).await?, waited());
        }
    }
    // The lease lapsing while the hold is judged.
    let target = due(&db.pool, rollout).await?;
    let before = state(&db.pool, rollout, node).await?;
    assert_eq!(
        check_queued(&db.pool, &target, Queue::ThenLapses).await?,
        Check::Refused(OpenRefusal::Lapsed)
    );
    assert_eq!(state(&db.pool, rollout, node).await?, before);
    assert!(requeue(&db.pool, &target, &RELEASE).await?);

    sqlx::query(sql!(
        "DELETE FROM node_reconcile_triggers WHERE node_id = $1"
    ))
    .bind(node)
    .execute(&db.pool)
    .await?;
    let target = due(&db.pool, rollout).await?;
    let Check::Asked(asked) = checked(&db.pool, &target).await? else {
        panic!("the unheld wakeup wasn't asked");
    };
    let woken = trigger().await?;
    assert!(woken.is_some());
    for _ in 0..2 {
        let target = due(&db.pool, rollout).await?;
        assert!(matches!(
            checked(&db.pool, &target).await?,
            Check::Waiting(Wait::Answer(_))
        ));
        assert_eq!(trigger().await?, woken);
    }

    // Held across the deadline below `max_attempts`, a re-ask is charged
    // without asking.
    let ahead = Duration::from_secs(60);
    age(&db.pool, AGE_ISSUE, node, POLICY.attempt_deadline - ahead).await?;
    age(&db.pool, AGE_ROUND, node, REPORT_MAX_AGE).await?;
    sqlx::query(held[0]).bind(node).execute(&db.pool).await?;
    let before = effects(&db.pool, rollout, node).await?;
    let target = due(&db.pool, rollout).await?;
    let unproven = Unproven::NoProof { round: asked.round };
    assert_eq!(
        check_queued(&db.pool, &target, Queue::HeldAdvancesClock(ahead * 2)).await?,
        Check::Charged {
            unproven: unproven.clone(),
            attempts: 1
        }
    );
    let after = effects(&db.pool, rollout, node).await?;
    assert_eq!(
        (after.trigger, after.observation),
        (before.trigger, before.observation)
    );
    assert_eq!(
        schedule(&db.pool, rollout, node).await?,
        ("pending".to_owned(), 1, true)
    );
    assert_eq!(
        item(&db.pool, rollout, node).await?.1,
        Some(unproven.to_string())
    );

    // The last lease waits on the hold until the deadline, then fails on the
    // unchanged stamp.
    age(&db.pool, AGE_ISSUE, node, POLICY.attempt_deadline - ahead).await?;
    sqlx::query(sql!(
        "UPDATE firewall_rules_rollout_items SET attempts = $2 WHERE node_id = $1"
    ))
    .bind(node)
    .bind(MAX_ATTEMPTS.cast_signed() - 1)
    .execute(&db.pool)
    .await?;
    let before = effects(&db.pool, rollout, node).await?;
    let target = due(&db.pool, rollout).await?;
    assert_eq!(
        checked(&db.pool, &target).await?,
        Check::Waiting(Wait::WakeHeld)
    );
    let target = due(&db.pool, rollout).await?;
    assert_eq!(
        check_queued(&db.pool, &target, Queue::HeldAdvancesClock(ahead * 2)).await?,
        Check::Failed {
            unproven: Unproven::NoProof { round: asked.round },
            attempts: MAX_ATTEMPTS
        }
    );
    let after = effects(&db.pool, rollout, node).await?;
    assert_eq!(
        (after.trigger, after.observation),
        (before.trigger, before.observation)
    );
    Ok(())
}

/// Catches a check that asks, waits, ends the lease or writes done under stale
/// authority. The last call shows the answer held was proof.
#[tokio::test(flavor = "current_thread")]
async fn a_check_under_stale_authority_changes_nothing() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (rollout, target, _) = issued_target(&db.pool, "rolling").await?;
    let node = target.node_id;
    let question = opened(&db.pool, &target).await?;
    let proof = [SlotOutcome::Verified];
    let proof = report(&db.pool, rollout, question, Census::Complete, &proof).await?;
    accepted(&db.pool, node, &proof).await?;
    make_checks_due(&db.pool, rollout).await?;
    let before = state(&db.pool, rollout, node).await?;
    for phase in ["paused", "aborted"] {
        set_phase(&db.pool, rollout, phase).await?;
        assert_eq!(
            checked(&db.pool, &target).await?,
            Check::Refused(OpenRefusal::NotChecking),
            "{phase}"
        );
    }
    set_phase(&db.pool, rollout, "rolling").await?;
    let forged = LeasedTarget {
        lease_token: Uuid::now_v7(),
        ..target.clone()
    };
    assert_eq!(
        checked(&db.pool, &forged).await?,
        Check::Refused(OpenRefusal::LeaseLost)
    );
    assert_eq!(
        check_with(&db.pool, &target, EPOCH + 1, Queue::Wake).await?,
        Check::Refused(OpenRefusal::EpochMismatch)
    );
    let bump = |by: i64| {
        sqlx::query(sql!(
            "UPDATE firewall_rules_node_assignments
             SET assignment_generation = assignment_generation + $2 WHERE node_id = $1"
        ))
        .bind(node)
        .bind(by)
        .execute(&db.pool)
    };
    bump(1).await?;
    assert_eq!(
        checked(&db.pool, &target).await?,
        Check::Refused(OpenRefusal::Superseded)
    );
    bump(-1).await?;
    assert_eq!(state(&db.pool, rollout, node).await?, before);

    lapse(&db.pool, rollout, node).await?;
    let lapsed = state(&db.pool, rollout, node).await?;
    assert_eq!(
        checked(&db.pool, &target).await?,
        Check::Refused(OpenRefusal::LeaseLost)
    );
    assert_eq!(state(&db.pool, rollout, node).await?, lapsed);
    sqlx::query(sql!(
        "UPDATE firewall_rules_rollout_items
         SET lease_expires_at = now() + interval '1 hour' WHERE node_id = $1"
    ))
    .bind(node)
    .execute(&db.pool)
    .await?;
    assert!(matches!(
        checked(&db.pool, &target).await?,
        Check::Done { .. }
    ));
    Ok(())
}

/// Catches a check that decides before the observation lock, so a report that
/// commits first isn't judged.
#[tokio::test(flavor = "current_thread")]
async fn a_report_that_reaches_the_observation_first_is_the_answer() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(5).await? else {
        return Ok(());
    };
    let (rollout, target, _) = issued_target(&db.pool, "rolling").await?;
    let node = target.node_id;
    let question = opened(&db.pool, &target).await?;
    make_checks_due(&db.pool, rollout).await?;
    let mismatch = [SlotOutcome::Failed(Failure::RulesMismatch)];
    let mismatch = report(&db.pool, rollout, question, Census::Complete, &mismatch).await?;

    let mut holder = db.pool.begin().await?;
    sqlx::query(sql!(
        "SELECT 1 FROM firewall_rules_node_observations WHERE node_id = $1 FOR UPDATE"
    ))
    .bind(node)
    .execute(&mut *holder)
    .await?;
    let pool = db.pool.clone();
    let reporting =
        tokio::spawn(async move { accept_report(&Db::from(pool), node, &mismatch).await });
    wait_for_lock_waiters(&db.pool, 1).await?;
    let checking = spawn_check(&db.pool, &target);
    wait_for_lock_waiters(&db.pool, 2).await?;
    holder.commit().await?;
    assert_eq!(
        tokio::time::timeout(WAIT, reporting).await???,
        Acceptance::Accepted
    );
    let Check::Retried { unproven, .. } = tokio::time::timeout(WAIT, checking).await??? else {
        panic!("the check didn't judge the report that committed first");
    };
    assert_eq!(
        unproven,
        Unproven::RulesMismatch {
            round: question.round
        }
    );
    Ok(())
}

/// Catches checks that don't serialize on the item, which would ask twice or
/// wake twice on one lease, and one that doesn't hold the header from its
/// checks to its commit, which would ask after a pause that locked it first.
#[tokio::test(flavor = "current_thread")]
async fn racing_checks_ask_once_and_a_pause_first_stops_them() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(5).await? else {
        return Ok(());
    };
    let (rollout, target, _) = issued_target(&db.pool, "rolling").await?;
    let node = target.node_id;
    make_checks_due(&db.pool, rollout).await?;
    let before = effects(&db.pool, rollout, node).await?;

    let mut pausing = hold_header(&Db::from(db.pool.clone()), rollout).await?;
    let checking = spawn_check(&db.pool, &target);
    wait_for_lock_waiters(&db.pool, 1).await?;
    set_phase(&mut pausing, rollout, "paused").await?;
    pausing.commit().await?;
    assert_eq!(
        tokio::time::timeout(WAIT, checking).await???,
        Check::Refused(OpenRefusal::NotChecking)
    );
    assert_eq!(effects(&db.pool, rollout, node).await?, before);
    set_phase(&db.pool, rollout, "rolling").await?;

    let holder = hold_header(&Db::from(db.pool.clone()), rollout).await?;
    let racing = [
        spawn_check(&db.pool, &target),
        spawn_check(&db.pool, &target),
    ];
    wait_for_lock_waiters(&db.pool, 2).await?;
    holder.commit().await?;
    let mut outcomes = Vec::new();
    for check in racing {
        outcomes.push(tokio::time::timeout(WAIT, check).await???);
    }
    assert!(
        matches!(
            outcomes[..],
            [Check::Asked(_), Check::Refused(OpenRefusal::LeaseLost)]
                | [Check::Refused(OpenRefusal::LeaseLost), Check::Asked(_)]
        ),
        "{outcomes:?}"
    );
    let generation = |effects: Effects| effects.trigger.map(|t| t.1);
    assert_eq!(
        generation(effects(&db.pool, rollout, node).await?),
        generation(before).map(|g| g + 1)
    );
    Ok(())
}

/// Catches a census incomplete for a reason other than ownership, or a slot
/// unknown for a reason other than ineligibility, taken as a match rather
/// than waited on while it settles, and an ineligible slot not taken as one.
#[tokio::test(flavor = "current_thread")]
async fn incomplete_answers_settle_rather_than_match() -> TestResult {
    use UnknownReason as R;
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (rollout, target, _) = issued_target(&db.pool, "rolling").await?;
    let node = target.node_id;
    assert!(requeue(&db.pool, &target, &RELEASE).await?);
    let incomplete = |gaps, extra_namespaces| Census::Incomplete {
        gaps,
        extra_namespaces,
    };
    // Classified here, so a new reason fails to compile. Ineligible is last:
    // its match is done, so a later case couldn't lease the target.
    let done = |reason| match reason {
        R::Ineligible => true,
        R::NamespaceMissing | R::NamespaceUnreadable | R::TableUnreadable | R::Unconfirmed => false,
    };
    let reasons = [
        R::NamespaceMissing,
        R::NamespaceUnreadable,
        R::TableUnreadable,
        R::Unconfirmed,
        R::Ineligible,
    ];
    let cases = [
        (
            incomplete(vec![CensusGap::ListingFailed], 0),
            SlotOutcome::Verified,
            false,
        ),
        (incomplete(Vec::new(), 1), SlotOutcome::Verified, false),
    ]
    .into_iter()
    .chain(reasons.map(|reason| (Census::Complete, SlotOutcome::Unknown(reason), done(reason))));
    for (census, outcome, done) in cases {
        let target = due(&db.pool, rollout).await?;
        let question = opened(&db.pool, &target).await?;
        let answer = report(
            &db.pool,
            rollout,
            question,
            census,
            std::slice::from_ref(&outcome),
        )
        .await?;
        accepted(&db.pool, node, &answer).await?;
        let expected = if done {
            Check::Done {
                round: question.round,
                attempts: target.attempts,
            }
        } else {
            Check::Waiting(Wait::Settling {
                round: question.round,
            })
        };
        assert_eq!(checked(&db.pool, &target).await?, expected, "{outcome:?}");
    }
    Ok(())
}

/// Catches an accepted answer taken as the current one though it names an
/// earlier generation, another revision or another manager epoch, and one of
/// another schema version read as this one rather than refused.
#[tokio::test(flavor = "current_thread")]
async fn an_answer_about_another_assignment_is_no_answer() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (rollout, target, stamp) = issued_target(&db.pool, "rolling").await?;
    let node = target.node_id;
    assert!(requeue(&db.pool, &target, &RELEASE).await?);
    let generation = stamp.assignment_generation;
    let revision = revision_of(&db.pool, rollout).await?;
    let foreign = [
        (1, generation - 1, revision, EPOCH),
        (1, generation, Uuid::now_v7(), EPOCH),
        (1, generation, revision, EPOCH + 1),
        (2, generation, revision, EPOCH),
    ];
    for (version, asked, revision, epoch) in foreign {
        let target = due(&db.pool, rollout).await?;
        let Check::Asked(question) = checked(&db.pool, &target).await? else {
            panic!("the due check didn't ask");
        };
        // A complete match in version 1's fields, but about something else or
        // in another version.
        let document = serde_json::json!({
            "schema_version": version,
            "round": question.round,
            "assignment_generation": asked,
            "revision_id": revision,
            "manager_epoch": epoch,
            "census": "complete",
            "census_gaps": [],
            "extra_namespaces": 0,
            "slots": [{"outcome": "verified", "slot_id": 0, "slot_generation": 1}],
        });
        sqlx::query(sql!(
            "UPDATE firewall_rules_node_observations
             SET accepted_round = pending_round,
                 accepted_round_issued_at = pending_round_issued_at,
                 accepted_report = $2::jsonb,
                 pending_round = NULL,
                 pending_round_issued_at = NULL,
                 pending_assignment_generation = NULL
             WHERE node_id = $1"
        ))
        .bind(node)
        .bind(document.to_string())
        .execute(&db.pool)
        .await?;
    }
    let target = due(&db.pool, rollout).await?;
    let unread = checked(&db.pool, &target).await;
    assert!(matches!(unread, Err(sqlx::Error::Decode(_))), "{unread:?}");
    Ok(())
}
