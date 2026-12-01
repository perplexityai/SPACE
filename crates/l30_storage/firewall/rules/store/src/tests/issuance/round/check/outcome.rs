//! Due checks that write their item's outcome: done, retried or failed, each
//! judged in the commit that writes it.

use super::*;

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

/// Catches a match that isn't written done in the commit that judges it, or
/// is judged ahead of a newer round, live or expired; a done that leaves a
/// schedule behind, gives the attempt back or rewrites the stamp; a canary's
/// done that touches its header; and a second call on the same lease that
/// writes again.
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

/// Catches a mismatch retried without a new round, so the next lease charges
/// it again, or with the attempt given back; a wait that charges; a mismatch
/// charged again once its successor expires before the deadline; and a retry
/// that rewrites the stamp or keeps no schedule, so a restarted controller
/// leases it early or issues again.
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
    /// The answer, or none before the round expires past the deadline.
    answer: Option<(Census, Vec<SlotOutcome>)>,
    /// Attempts charged before the check's lease.
    charged: i64,
    unproven: fn(u64) -> Unproven,
    fails: bool,
}

/// Catches an unowned census retried rather than failed, or a mismatch it
/// outranks; a lease that is the item's last not failed, or failed with a
/// round asked or a wakeup queued; a failure that isn't counted once; and a
/// failed item a repeated call or a redrive touches.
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
    let cases = [
        Settled {
            answer: Some((
                unowned(),
                vec![
                    SlotOutcome::Applying,
                    SlotOutcome::Failed(Failure::RulesMismatch),
                ],
            )),
            charged: 0,
            unproven: |round| Unproven::RulesMismatch { round },
            fails: false,
        },
        Settled {
            answer: Some((unowned(), vec![SlotOutcome::Applying])),
            charged: 0,
            unproven: |round| Unproven::CensusUnowned { round },
            fails: true,
        },
        Settled {
            answer: Some((Census::Complete, MISMATCH.to_vec())),
            charged: last,
            unproven: |round| Unproven::RulesMismatch { round },
            fails: true,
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
            Some((census, slots)) => {
                answer(&db.pool, rollout, node, question, census, &slots).await?;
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
                matches!(outcome, Check::Retried { unproven: u, .. } if u == unproven),
                "{outcome:?}"
            );
            set_phase(&db.pool, rollout, "aborted").await?;
            continue;
        }
        assert_eq!(
            outcome,
            Check::Failed {
                unproven,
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

/// Catches a charge that asks over a held trigger, reviving or resetting it,
/// or that charges without the new round it pairs with; and a retry or a held
/// wait that ends a lease lapsed while the wakeup or the hold waited, or after
/// the round was asked.
#[tokio::test(flavor = "current_thread")]
async fn a_held_wakeup_never_charges() -> TestResult {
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
    let after = effects(&db.pool, rollout, node).await?;
    assert_eq!(
        (after.trigger, after.observation),
        (before.0.trigger, before.0.observation)
    );
    assert_eq!(schedule(&db.pool, rollout, node).await?, waited());
    Ok(())
}

/// Catches a match taken as proof, or a mismatch or unowned census charged or
/// failed, though its round was asked before issuance or `proof_max_age` or
/// longer ago; an early verdict asked again, or charged, while its round is
/// current; a stale answer asked again with a charge before the attempt
/// deadline, or free after it; a complete census with no slots refused as
/// proof, or done keeping the last error; and a policy whose proof could go
/// stale before it's first checked.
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
    // Each verdict asked before issuance settles while its round is current,
    // then is asked again.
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
/// locked the node's assignment first must be seen, not overwritten by a done
/// on the old generation.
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
