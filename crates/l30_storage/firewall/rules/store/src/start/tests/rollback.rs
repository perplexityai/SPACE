//! Rollbacks through the start's own path, with its fixtures.

use super::*;

/// Roll back to `target`, or the derived former default, against `expected`.
async fn roll_back_by(
    pool: &PgPool,
    expected_adopted: AdoptedRevision,
    target: Option<RevisionId>,
    mut targets: Fixture,
) -> Result<StartedRollout, StartError> {
    let rollback = StartRollback {
        actor: UserId::from_uuid(SEED_USER_ID),
        reason: REASON.to_owned(),
        target,
        expected_adopted,
    };
    rollback_with(&Db::from(pool.clone()), &rollback, &mut targets).await
}

async fn roll_back(
    pool: &PgPool,
    expected: RevisionId,
    target: Option<RevisionId>,
) -> Result<StartedRollout, StartError> {
    let expected = AdoptedRevision::Revision(expected);
    roll_back_by(pool, expected, target, Fixture::default()).await
}

/// Push `revision` against `base` and complete it.
async fn push(
    pool: &PgPool,
    base: RevisionId,
    revision: &FirewallRuleRevision,
) -> TestResult<RevisionId> {
    let started = start(pool, AdoptedRevision::Revision(base), revision).await?;
    complete(pool, &started).await?;
    Ok(started.revision_id)
}

/// `rollout`'s revision.
async fn to_revision(pool: &PgPool, rollout: RolloutId) -> TestResult<RevisionId> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT to_revision_id FROM firewall_rules_rollouts WHERE id = $1"
    ))
    .bind(rollout)
    .fetch_one(pool)
    .await?)
}

/// Catches a derived target that isn't the default from before the latest
/// rollout (the latest completion itself, an older one, or the latest taken
/// in id order, which an API host's clock skews), an undo of an undo that
/// can't go forward again, a named former default refused for not being the
/// previous one, and a rollback that saves a copy of its revision, reviews it
/// against anything but the current default, or targets other nodes than a
/// push would.
#[tokio::test(flavor = "current_thread")]
async fn a_rollback_targets_a_former_default() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let nodes = online_nodes(pool, 2).await?;
    let (a_rules, b_rules) = (revision(&[dns()]), revision(&[dns(), web()]));
    let a = adopt(pool, &a_rules).await?;
    // A push aborted after A completed, from a host whose clock lags: its id
    // sorts first.
    sqlx::query(sql!(
        "WITH b AS (
             INSERT INTO firewall_rules_revisions (id, ruleset_format_version, ruleset)
             VALUES (gen_random_uuid(), 1, '[]') RETURNING id)
         INSERT INTO firewall_rules_rollouts (id, to_revision_id, phase, reason, finished_at)
         SELECT '00000000-0000-7000-8000-000000000000', id, 'aborted', 'lagging', clock_timestamp()
         FROM b"
    ))
    .execute(pool)
    .await?;
    let (revisions, ..) = saved_rows(pool).await?;

    let back = roll_back(pool, a, None).await?;
    assert_eq!(
        (back.revision_id, back.review),
        (
            a,
            Review::Against {
                base: a,
                diff: diff(&a_rules, &a_rules)
            }
        )
    );
    set_phase(pool, back.rollout_id, "aborted").await?;

    let b = push(pool, a, &b_rules).await?;
    let back = roll_back(pool, b, None).await?;
    assert_eq!(
        (back.revision_id, back.review.clone()),
        (
            a,
            Review::Against {
                base: b,
                diff: diff(&b_rules, &a_rules)
            }
        )
    );
    // The header names A's own row while B is the default.
    assert_eq!(to_revision(pool, back.rollout_id).await?, a);
    assert_eq!(targets_of(pool, back.rollout_id).await?, nodes);
    assert_eq!(saved_rows(pool).await?.0, revisions + 1);
    complete(pool, &back).await?;
    // A, B, then back to A: the default before that is B.
    let forward = roll_back(pool, a, None).await?;
    assert_eq!(forward.revision_id, b);
    complete(pool, &forward).await?;

    let c = push(pool, b, &revision(&[ssh()])).await?;
    assert_eq!(roll_back(pool, c, Some(a)).await?.revision_id, a);
    Ok(())
}

/// Roll back as `roll_back_by` does and expect `expected`, with nothing
/// written.
async fn refused(
    pool: &PgPool,
    expected_adopted: AdoptedRevision,
    target: Option<RevisionId>,
    targets: Fixture,
    expected: StartError,
) -> TestResult {
    let before = state(pool).await?;
    let refused = roll_back_by(pool, expected_adopted, target, targets).await;
    assert_eq!(
        refused.err().map(|error| format!("{error:?}")),
        Some(format!("{expected:?}"))
    );
    assert_eq!(state(pool).await?, before, "{expected:?}");
    Ok(())
}

/// Catches a refused rollback that writes anything; one that starts with
/// nothing adopted before the latest rollout, or names a revision no
/// completion adopted; an unknown revision taken for one never adopted; one
/// that waits on or aborts an unfinished rollout; and one whose precondition
/// isn't the push's, or that qualifies another revision than its target.
#[tokio::test(flavor = "current_thread")]
async fn a_refused_rollback_writes_nothing() -> TestResult {
    use StartError::{NeverAdopted, NoFormerDefault, UnknownRevision};
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = online_nodes(pool, 1).await?[0];
    let none = AdoptedRevision::NoRevision;
    let any = Fixture::default;

    let aborted = start(pool, none, &revision(&[web()])).await?;
    set_phase(pool, aborted.rollout_id, "aborted").await?;
    let never = aborted.revision_id;

    // A first push completed: nothing was adopted before it.
    let a = adopt(pool, &revision(&[dns(), ssh()])).await?;
    let at_a = AdoptedRevision::Revision(a);
    refused(pool, at_a, None, any(), NoFormerDefault).await?;
    refused(pool, at_a, Some(never), any(), NeverAdopted(never)).await?;
    let unknown = RevisionId(Uuid::now_v7());
    refused(pool, at_a, Some(unknown), any(), UnknownRevision(unknown)).await?;
    let stale = StartError::Stale { adopted: at_a };
    refused(pool, none, Some(a), any(), stale).await?;

    // Only the target holds `ssh`, which the node can't enforce.
    let b = push(pool, a, &revision(&[dns()])).await?;
    let at_b = AdoptedRevision::Revision(b);
    let pinned = Fixture {
        incompatible: Some((node, id("ssh"))),
        hold: None,
    };
    refused(pool, at_b, None, pinned, StartError::Unqualified(node)).await?;

    let unfinished = start(pool, at_b, &revision(&[web()])).await?;
    let in_progress = StartError::RolloutInProgress(unfinished.rollout_id);
    refused(pool, at_b, Some(a), any(), in_progress).await?;
    Ok(())
}

/// Catches history read before the control lock, which misses a completion
/// that commits while the rollback waits for the lock and so rolls back to
/// the default from before the one that completion replaced.
#[tokio::test(flavor = "current_thread")]
async fn a_rollback_reads_the_history_a_racing_completion_left() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(5).await? else {
        return Ok(());
    };
    let pool = &db.pool;
    online_nodes(pool, 1).await?;
    let a = adopt(pool, &revision(&[dns()])).await?;
    let b = push(pool, a, &revision(&[web()])).await?;
    let c = start(pool, AdoptedRevision::Revision(b), &revision(&[ssh()])).await?;

    // As completion does: the control row, then the finish and the adoption.
    let mut completing = pool.begin().await?;
    lock_control(&mut *completing).await?;
    set_phase(&mut *completing, c.rollout_id, "completed").await?;
    sqlx::query(sql!(
        "UPDATE firewall_rules_control SET enrollment_default_revision_id = $1"
    ))
    .bind(c.revision_id)
    .execute(&mut *completing)
    .await?;
    let racing = tokio::spawn({
        let pool = pool.clone();
        async move { roll_back(&pool, c.revision_id, None).await }
    });
    wait_for_lock_waiters(pool, 1).await?;
    completing.commit().await?;
    assert_eq!(racing.await??.revision_id, b);
    Ok(())
}
