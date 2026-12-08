//! Due checks that write their item's outcome: done, retried or failed.

use super::*;

mod complete;

const PROOF: [SlotOutcome; 2] = [
    SlotOutcome::Verified,
    SlotOutcome::Unknown(UnknownReason::Ineligible),
];
const MISMATCH: [SlotOutcome; 1] = [SlotOutcome::Failed(Failure::RulesMismatch)];

/// `node` answers `question` with `slots`.
async fn answer(
    pool: &PgPool,
    rollout: RolloutId,
    node: NodeId,
    question: PendingRound,
    census: Census,
    slots: &[SlotOutcome],
) -> TestResult {
    let answer = report(pool, rollout, question, census, slots).await?;
    accepted(pool, node, &answer).await
}

/// `node` answers `question` that it refused the ruleset before accepting it,
/// with `error`.
async fn node_refused(
    pool: &PgPool,
    rollout: RolloutId,
    node: NodeId,
    question: PendingRound,
    error: &str,
) -> TestResult {
    let revision = RevisionId(revision_of(pool, rollout).await?);
    let (round, generation) = (question.round, question.assignment_generation);
    let refusal = Report::install_refused(round, generation, revision, EPOCH, error.into())?;
    accepted(pool, node, &refusal).await
}

/// `node`'s item: phase, attempts, last error, and whether a check is
/// scheduled.
async fn outcome_of(
    pool: &PgPool,
    rollout: RolloutId,
    node: NodeId,
) -> TestResult<(String, i64, Option<String>, bool)> {
    Ok(sqlx::query_as(sql!(
        "SELECT phase, attempts, last_error, next_check_at IS NOT NULL
         FROM firewall_rules_rollout_items WHERE rollout_id = $1 AND node_id = $2"
    ))
    .bind(rollout)
    .bind(node)
    .fetch_one(pool)
    .await?)
}

async fn failed_items(pool: &PgPool, rollout: RolloutId) -> TestResult<i64> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT count(*) FROM firewall_rules_rollout_items
         WHERE rollout_id = $1 AND phase = 'failed'"
    ))
    .bind(rollout)
    .fetch_one(pool)
    .await?)
}

/// Catches a match not written done in the commit that judges it, or judged
/// ahead of a newer round. Also a done that keeps a schedule, refunds,
/// restamps, touches a canary's header or writes twice.
#[tokio::test(flavor = "current_thread")]
async fn a_fresh_match_is_done_once() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (rollout, target, stamp) = issued_target(&db.pool, "canary").await?;
    let node = target.node_id;
    let earlier = Requeue::Retry {
        next_check_in: Duration::ZERO,
        error: Some("an earlier round".to_owned()),
    };
    assert!(requeue(&db.pool, &target, &earlier).await?);
    let target = due(&db.pool, rollout).await?;
    let question = opened(&db.pool, &target).await?;
    answer(&db.pool, rollout, node, question, Census::Complete, &PROOF).await?;
    // The same proof behind a newer round.
    let newer = opened(&db.pool, &target).await?;
    assert_eq!(
        checked(&db.pool, &target).await?,
        Check::Waiting(Wait::Answer(newer))
    );
    age(&db.pool, AGE_ROUND, node, REPORT_MAX_AGE).await?;
    let target = due(&db.pool, rollout).await?;
    let Check::Asked(question) = checked(&db.pool, &target).await? else {
        panic!("the expired round wasn't asked again");
    };
    answer(&db.pool, rollout, node, question, Census::Complete, &PROOF).await?;
    let target = due(&db.pool, rollout).await?;
    let header = || async {
        sqlx::query_scalar::<_, String>(sql!(
            "SELECT to_jsonb(r)::text FROM firewall_rules_rollouts r WHERE id = $1"
        ))
        .bind(rollout)
        .fetch_one(&db.pool)
        .await
    };
    let before = header().await?;

    assert_eq!(
        checked(&db.pool, &target).await?,
        Check::Done {
            round: question.round,
            attempts: target.attempts
        }
    );
    assert_eq!(
        outcome_of(&db.pool, rollout, node).await?,
        (
            "done".to_owned(),
            target.attempts.cast_signed(),
            None,
            false
        )
    );
    let done = effects(&db.pool, rollout, node).await?;
    assert_eq!(
        done.stamp,
        Some((
            Some(stamp.assignment_generation.cast_signed()),
            Some(stamp.issued_at),
            None
        ))
    );
    assert_eq!(header().await?, before);

    let unchanged = row(&db.pool, rollout, node).await?;
    assert_eq!(
        checked(&db.pool, &target).await?,
        Check::Refused(OpenRefusal::LeaseLost)
    );
    assert_eq!(row(&db.pool, rollout, node).await?, unchanged);
    Ok(())
}

/// Catches a mismatch retried without a new round, refunded, restamped or left
/// unscheduled, and a wait, or an expired successor before the deadline, that
/// charges again.
#[tokio::test(flavor = "current_thread")]
async fn a_mismatch_charges_once_per_round() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (rollout, target, stamp) = issued_target(&db.pool, "rolling").await?;
    let node = target.node_id;
    make_checks_due(&db.pool, rollout).await?;
    let question = opened(&db.pool, &target).await?;
    answer(
        &db.pool,
        rollout,
        node,
        question,
        Census::Complete,
        &MISMATCH,
    )
    .await?;

    let Check::Retried {
        unproven,
        asked,
        attempts,
    } = checked(&db.pool, &target).await?
    else {
        panic!("the mismatch wasn't retried");
    };
    let unproven_error = unproven.to_string();
    assert_eq!(
        (unproven, asked.round, attempts),
        (
            Unproven::RulesMismatch {
                round: question.round
            },
            question.round + 1,
            1
        )
    );
    assert_eq!(unproven_error, "round 1 found a slot enforcing other rules");
    assert_eq!(
        outcome_of(&db.pool, rollout, node).await?,
        ("pending".to_owned(), 1, Some(unproven_error), true)
    );
    // A restarted controller finds it scheduled, and the same stamp.
    assert!(lease(&db.pool, rollout, 1).await?.is_empty());
    let target = due(&db.pool, rollout).await?;
    assert_eq!(
        target.work,
        Work::Check {
            assignment_generation: stamp.assignment_generation,
            issued_at: stamp.issued_at
        }
    );

    assert_eq!(
        checked(&db.pool, &target).await?,
        Check::Waiting(Wait::Answer(asked))
    );
    assert_eq!(schedule(&db.pool, rollout, node).await?.1, 1);

    age(&db.pool, AGE_ROUND, node, REPORT_MAX_AGE).await?;
    let target = due(&db.pool, rollout).await?;
    let Check::Asked(third) = checked(&db.pool, &target).await? else {
        panic!("the expired round wasn't asked again");
    };
    assert_eq!(third.round, asked.round + 1);
    assert_eq!(schedule(&db.pool, rollout, node).await?.1, 1);
    Ok(())
}

struct Settled {
    /// The answer, the node's refusal before acceptance, or none before the
    /// round expires past the deadline.
    answer: Option<Result<(Census, Vec<SlotOutcome>), NodeRefused>>,
    /// Attempts charged before the check's lease.
    charged: i64,
    unproven: fn(u64) -> Unproven,
    fails: bool,
}

/// The node's answer that it refused the ruleset before accepting it.
#[derive(Debug)]
struct NodeRefused;

/// Catches an unowned census retried rather than failed, a last lease not
/// failed or failed with a round or wakeup, and a failure miscounted; an
/// install refusal judged as a mismatch, without its slot and error, or more
/// harshly than one, and a node's refusal not judged as one. Also a failed
/// item that a repeated call or a redrive touches.
#[tokio::test(flavor = "current_thread")]
async fn settled_answers_take_their_outcome() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let unowned = || Census::Incomplete {
        gaps: vec![CensusGap::Unowned, CensusGap::ListingFailed],
        extra_namespaces: 2,
    };
    let last = MAX_ATTEMPTS.cast_signed() - 1;
    // Named over the mismatch beside it.
    let refused = || {
        let error = "nft said no".to_owned();
        [
            MISMATCH[0].clone(),
            SlotOutcome::Failed(Failure::InstallRefused { error }),
        ]
        .to_vec()
    };
    let install_refused = |round| Unproven::InstallRefused {
        round,
        slot_id: Some(1),
        error: "nft said no".into(),
    };
    let refused_by_node = |round| Unproven::InstallRefused {
        round,
        slot_id: None,
        error: "nft said no".into(),
    };
    assert_eq!(
        install_refused(3).to_string(),
        "round 3: slot 1 refused the install: nft said no"
    );
    assert_eq!(
        Unproven::InstallRefused {
            round: 3,
            slot_id: Some(1),
            error: String::new(),
        }
        .to_string(),
        "round 3: slot 1 refused the install"
    );
    assert_eq!(
        refused_by_node(3).to_string(),
        "round 3: the node refused the install: nft said no"
    );
    let cases = [
        Settled {
            answer: Some(Ok((
                unowned(),
                vec![
                    SlotOutcome::Applying,
                    SlotOutcome::Failed(Failure::RulesMismatch),
                ],
            ))),
            charged: 0,
            unproven: |round| Unproven::RulesMismatch { round },
            fails: false,
        },
        Settled {
            answer: Some(Ok((unowned(), vec![SlotOutcome::Applying]))),
            charged: 0,
            unproven: |round| Unproven::CensusUnowned { round },
            fails: true,
        },
        Settled {
            answer: Some(Ok((Census::Complete, MISMATCH.to_vec()))),
            charged: last,
            unproven: |round| Unproven::RulesMismatch { round },
            fails: true,
        },
        Settled {
            answer: Some(Ok((Census::Complete, refused()))),
            charged: 0,
            unproven: install_refused,
            fails: false,
        },
        Settled {
            answer: Some(Ok((Census::Complete, refused()))),
            charged: last,
            unproven: install_refused,
            fails: true,
        },
        Settled {
            answer: Some(Err(NodeRefused)),
            charged: 0,
            unproven: refused_by_node,
            fails: false,
        },
        Settled {
            answer: None,
            charged: last,
            unproven: |round| Unproven::NoProof { round },
            fails: true,
        },
    ];
    for case in cases {
        let (rollout, target, _) = issued_target(&db.pool, "rolling").await?;
        let node = target.node_id;
        assert!(requeue(&db.pool, &target, &RELEASE).await?);
        sqlx::query(sql!(
            "UPDATE firewall_rules_rollout_items SET attempts = $2 WHERE node_id = $1"
        ))
        .bind(node)
        .bind(case.charged)
        .execute(&db.pool)
        .await?;
        let target = due(&db.pool, rollout).await?;
        let question = opened(&db.pool, &target).await?;
        match case.answer {
            Some(Ok((census, slots))) => {
                answer(&db.pool, rollout, node, question, census, &slots).await?;
            }
            Some(Err(NodeRefused)) => {
                node_refused(&db.pool, rollout, node, question, "nft said no").await?;
            }
            None => {
                age(&db.pool, AGE_ROUND, node, REPORT_MAX_AGE).await?;
                age(&db.pool, AGE_ISSUE, node, POLICY.attempt_deadline).await?;
            }
        }
        let unproven = (case.unproven)(question.round);
        let before = effects(&db.pool, rollout, node).await?;
        let outcome = checked(&db.pool, &target).await?;
        if !case.fails {
            assert!(
                matches!(&outcome, Check::Retried { unproven: u, .. } if *u == unproven),
                "{outcome:?}"
            );
            set_phase(&db.pool, rollout, "aborted").await?;
            continue;
        }
        assert_eq!(
            outcome,
            Check::Failed {
                unproven: unproven.clone(),
                attempts: target.attempts
            }
        );
        let failed = (
            "failed".to_owned(),
            target.attempts.cast_signed(),
            Some(unproven.to_string()),
            false,
        );
        assert_eq!(outcome_of(&db.pool, rollout, node).await?, failed);
        let after = effects(&db.pool, rollout, node).await?;
        assert_eq!(
            (after.trigger, after.observation),
            (before.trigger, before.observation),
            "{unproven:?}"
        );
        assert_eq!(failed_items(&db.pool, rollout).await?, 1);

        let unchanged = row(&db.pool, rollout, node).await?;
        assert_eq!(
            checked(&db.pool, &target).await?,
            Check::Refused(OpenRefusal::LeaseLost)
        );
        assert_eq!(
            redrive_expired(&db.pool, rollout, MAX_ATTEMPTS).await?,
            RedriveReport::default()
        );
        assert_eq!(row(&db.pool, rollout, node).await?, unchanged);
        set_phase(&db.pool, rollout, "aborted").await?;
    }
    Ok(())
}

/// Catches a charge that asks over a held trigger, or before the deadline is
/// charged or without its new round. Also a retry or held wait that ends a
/// lease lapsed before its write, and a held charge past the deadline left
/// uncharged or asked.
#[tokio::test(flavor = "current_thread")]
async fn a_held_wakeup_charges_only_past_the_deadline() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (rollout, target, _) = issued_target(&db.pool, "rolling").await?;
    let node = target.node_id;
    make_checks_due(&db.pool, rollout).await?;
    let question = opened(&db.pool, &target).await?;
    answer(
        &db.pool,
        rollout,
        node,
        question,
        Census::Complete,
        &MISMATCH,
    )
    .await?;
    let answered = state(&db.pool, rollout, node).await?;
    assert_eq!(
        check_queued(&db.pool, &target, Queue::ThenLapses).await?,
        Check::Refused(OpenRefusal::Lapsed)
    );
    assert_eq!(state(&db.pool, rollout, node).await?, answered);
    assert_eq!(
        check_queued(&db.pool, &target, Queue::LapsesAfterAsking(LEASE)).await?,
        Check::Refused(OpenRefusal::Lapsed)
    );
    assert_eq!(state(&db.pool, rollout, node).await?, answered);

    sqlx::query(sql!(
        "UPDATE node_reconcile_triggers
         SET attempts = 3, last_error = 'unreachable',
             next_attempt_at = now() + interval '30 seconds'
         WHERE node_id = $1"
    ))
    .bind(node)
    .execute(&db.pool)
    .await?;
    let before = state(&db.pool, rollout, node).await?;

    assert_eq!(
        check_queued(&db.pool, &target, Queue::ThenLapses).await?,
        Check::Refused(OpenRefusal::Lapsed)
    );
    assert_eq!(state(&db.pool, rollout, node).await?, before);

    assert_eq!(
        checked(&db.pool, &target).await?,
        Check::Waiting(Wait::WakeHeld)
    );
    let left = (before.0.trigger, before.0.observation);
    let after = effects(&db.pool, rollout, node).await?;
    assert_eq!((after.trigger, after.observation), left);
    assert_eq!(schedule(&db.pool, rollout, node).await?, waited());

    // Past the deadline, every lease charges the same round, never asking.
    age(&db.pool, AGE_ISSUE, node, POLICY.attempt_deadline).await?;
    let unproven = Unproven::RulesMismatch {
        round: question.round,
    };
    for attempts in 1..=2 {
        let target = due(&db.pool, rollout).await?;
        assert_eq!(
            checked(&db.pool, &target).await?,
            Check::Charged {
                unproven: unproven.clone(),
                attempts
            }
        );
        let after = effects(&db.pool, rollout, node).await?;
        assert_eq!((after.trigger, after.observation), left);
        assert_eq!(
            outcome_of(&db.pool, rollout, node).await?,
            (
                "pending".to_owned(),
                attempts.cast_signed(),
                Some(unproven.to_string()),
                true
            )
        );
    }
    Ok(())
}

/// Catches a check held past the deadline that waits uncharged, asks, keeps
/// the observation row it created, or fails early, with another reason or
/// unseen by the gate.
#[tokio::test(flavor = "current_thread")]
async fn a_check_never_asked_is_charged_past_the_deadline_until_it_fails() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (rollout, target, _) = issued_target(&db.pool, "rolling").await?;
    let node = target.node_id;
    assert!(requeue(&db.pool, &target, &RELEASE).await?);
    enqueue_triggers(&db.pool, [node], ReconcileReason::NodeUpdated).await?;
    sqlx::query(sql!(
        "UPDATE node_reconcile_triggers
         SET attempts = 3, last_error = 'unreachable',
             next_attempt_at = now() + interval '30 seconds'
         WHERE node_id = $1"
    ))
    .bind(node)
    .execute(&db.pool)
    .await?;
    age(&db.pool, AGE_ISSUE, node, POLICY.attempt_deadline).await?;
    let untouched = || async {
        let effects = effects(&db.pool, rollout, node).await?;
        TestResult::Ok((effects.assignment, effects.trigger, effects.observation))
    };
    let before = untouched().await?;
    assert!(before.1.is_some());
    assert_eq!(before.2, None);
    let never_asked = "the node's trigger stayed held, so it was never asked";

    let target = due(&db.pool, rollout).await?;
    assert_eq!(
        checked(&db.pool, &target).await?,
        Check::Charged {
            unproven: Unproven::WakeHeld,
            attempts: 1
        }
    );
    assert_eq!(untouched().await?, before);
    assert_eq!(
        outcome_of(&db.pool, rollout, node).await?,
        ("pending".to_owned(), 1, Some(never_asked.to_owned()), true)
    );

    sqlx::query(sql!(
        "UPDATE firewall_rules_rollout_items SET attempts = $2 WHERE node_id = $1"
    ))
    .bind(node)
    .bind(MAX_ATTEMPTS.cast_signed() - 1)
    .execute(&db.pool)
    .await?;
    let target = due(&db.pool, rollout).await?;
    assert_eq!(
        checked(&db.pool, &target).await?,
        Check::Failed {
            unproven: Unproven::WakeHeld,
            attempts: MAX_ATTEMPTS
        }
    );
    assert_eq!(untouched().await?, before);
    assert_eq!(
        outcome_of(&db.pool, rollout, node).await?,
        (
            "failed".to_owned(),
            MAX_ATTEMPTS.cast_signed(),
            Some(never_asked.to_owned()),
            false
        )
    );
    assert_eq!(failed_items(&db.pool, rollout).await?, 1);
    Ok(())
}

/// Catches a verdict that counts though its round was asked before issuance or
/// too long ago, an early one asked again before it's 10 s old, and a stale
/// answer charged wrongly around the deadline. Also an empty complete census
/// refused as proof, a done keeping the last error, and a too-short
/// `proof_max_age`.
#[tokio::test(flavor = "current_thread")]
async fn a_stale_or_early_match_is_asked_again_not_done() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (rollout, target, _) = issued_target(&db.pool, "rolling").await?;
    let node = target.node_id;
    let short = CheckPolicy {
        proof_max_age: REPORT_MAX_AGE + POLICY.revisit_in,
        ..POLICY
    };
    let before = state(&db.pool, rollout, node).await?;
    let mut conn = db.pool.acquire().await?;
    check_target(&mut conn, &target, EPOCH, &short, &mut Queue::Wake)
        .await
        .expect_err("a proof_max_age that could go stale before its first check");
    drop(conn);
    assert_eq!(state(&db.pool, rollout, node).await?, before);
    assert!(requeue(&db.pool, &target, &RELEASE).await?);

    let unowned = Census::Incomplete {
        gaps: vec![CensusGap::Unowned],
        extra_namespaces: 0,
    };
    // An early verdict settles while its round is current, then is asked again.
    let mut target = due(&db.pool, rollout).await?;
    let mut early = opened(&db.pool, &target).await?;
    let verdicts = [
        (Census::Complete, &MISMATCH[..]),
        (unowned.clone(), &PROOF[..]),
        (Census::Complete, &PROOF[..]),
    ];
    for (i, (census, slots)) in verdicts.into_iter().enumerate() {
        if i > 0 {
            age(&db.pool, AGE_ANSWER, node, REPORT_MAX_AGE).await?;
            let asking = due(&db.pool, rollout).await?;
            let Check::Asked(again) = checked(&db.pool, &asking).await? else {
                panic!("early round {} wasn't asked again", early.round);
            };
            early = again;
            target = due(&db.pool, rollout).await?;
        }
        answer(&db.pool, rollout, node, early, census.clone(), slots).await?;
        sqlx::query(sql!(
            "UPDATE firewall_rules_rollout_items SET issued_at = clock_timestamp() WHERE node_id = $1"
        ))
        .bind(node)
        .execute(&db.pool)
        .await?;
        assert_eq!(
            checked(&db.pool, &target).await?,
            Check::Waiting(Wait::Settling { round: early.round }),
            "{census:?} {slots:?}"
        );
        assert_eq!(schedule(&db.pool, rollout, node).await?, waited());
    }

    // Asked after issuance, but too long ago.
    age(&db.pool, AGE_ISSUE, node, Duration::from_secs(800)).await?;
    age(&db.pool, AGE_ANSWER, node, Duration::from_secs(700)).await?;
    let target = due(&db.pool, rollout).await?;
    let Check::Asked(stale) = checked(&db.pool, &target).await? else {
        panic!("the stale match wasn't asked again");
    };
    assert_eq!(schedule(&db.pool, rollout, node).await?, waited());

    answer(&db.pool, rollout, node, stale, Census::Complete, &MISMATCH).await?;
    age(&db.pool, AGE_ANSWER, node, Duration::from_secs(700)).await?;
    let target = due(&db.pool, rollout).await?;
    let Check::Asked(stale) = checked(&db.pool, &target).await? else {
        panic!("the stale mismatch wasn't asked again");
    };
    assert_eq!(schedule(&db.pool, rollout, node).await?, waited());

    answer(&db.pool, rollout, node, stale, Census::Complete, &PROOF).await?;
    age(&db.pool, AGE_ANSWER, node, Duration::from_secs(700)).await?;
    age(&db.pool, AGE_ISSUE, node, POLICY.attempt_deadline).await?;
    let target = due(&db.pool, rollout).await?;
    let Check::Retried {
        unproven,
        asked,
        attempts,
    } = checked(&db.pool, &target).await?
    else {
        panic!("the stale match wasn't charged past the deadline");
    };
    assert_eq!(
        (unproven, attempts),
        (Unproven::NoProof { round: stale.round }, 1)
    );

    answer(&db.pool, rollout, node, asked, unowned, &PROOF).await?;
    age(&db.pool, AGE_ANSWER, node, Duration::from_secs(700)).await?;
    let target = due(&db.pool, rollout).await?;
    let Check::Retried {
        unproven,
        asked: last,
        attempts,
    } = checked(&db.pool, &target).await?
    else {
        panic!("the stale unowned census wasn't charged past the deadline");
    };
    assert_eq!(
        (unproven, attempts),
        (Unproven::NoProof { round: asked.round }, 2)
    );

    // Complete with no slots: nothing on the node to enforce.
    answer(&db.pool, rollout, node, last, Census::Complete, &[]).await?;
    let target = due(&db.pool, rollout).await?;
    assert_eq!(
        checked(&db.pool, &target).await?,
        Check::Done {
            round: last.round,
            attempts: 3
        }
    );
    // The retries left an error.
    assert_eq!(
        outcome_of(&db.pool, rollout, node).await?,
        ("done".to_owned(), 3, None, false)
    );
    Ok(())
}

/// Catches a done that doesn't serialize with reassignment: a supersede that
/// locked first must be seen.
#[tokio::test(flavor = "current_thread")]
async fn a_reassignment_that_locks_first_stops_done() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(5).await? else {
        return Ok(());
    };
    let (rollout, target, _) = issued_target(&db.pool, "rolling").await?;
    let node = target.node_id;
    make_checks_due(&db.pool, rollout).await?;
    let question = opened(&db.pool, &target).await?;
    answer(&db.pool, rollout, node, question, Census::Complete, &PROOF).await?;
    let before = row(&db.pool, rollout, node).await?;

    let mut superseding = db.pool.begin().await?;
    sqlx::query(sql!(
        "UPDATE firewall_rules_node_assignments
         SET assignment_generation = assignment_generation + 1 WHERE node_id = $1"
    ))
    .bind(node)
    .execute(&mut *superseding)
    .await?;
    let checking = spawn_check(&db.pool, &target);
    wait_for_lock_waiters(&db.pool, 1).await?;
    superseding.commit().await?;
    assert_eq!(
        tokio::time::timeout(WAIT, checking).await???,
        Check::Refused(OpenRefusal::Superseded)
    );
    assert_eq!(row(&db.pool, rollout, node).await?, before);
    Ok(())
}
