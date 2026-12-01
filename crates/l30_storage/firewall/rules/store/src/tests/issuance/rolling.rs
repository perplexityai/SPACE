//! A rolling target's issue-and-release.

use super::*;

async fn issue_rolling(
    pool: &PgPool,
    target: &LeasedTarget,
    mut queue: Queue,
) -> Result<Issuance, sqlx::Error> {
    let mut conn = pool.acquire().await?;
    issue_and_release(&mut conn, target, FIRST_CHECK_IN, &mut queue)
        .await
        .map_err(sqlx::Error::from)
}

/// Catches a rolling issuance in canary, which would issue a canary outside
/// its own verb, or while paused; a release committed apart from the
/// issuance, which a crash between them would leave issued and in flight;
/// an issuance that leaves its lease in flight or keeps its attempt; and a
/// header lock a pause doesn't wait behind.
#[tokio::test(flavor = "current_thread")]
async fn a_rolling_issue_releases_its_lease_in_the_same_commit() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(5).await? else {
        return Ok(());
    };
    let rollout = rollout(&db.pool, "canary").await?;
    let nodes = online_nodes(&db.pool, 1).await?;
    let node = nodes[0];
    save_targets(&db.pool, rollout, &nodes).await?;
    let target = lease(&db.pool, rollout, 1).await?.remove(0);
    let leased = lease_of(&db.pool, rollout, node).await?;

    for phase in ["canary", "paused"] {
        set_phase(&db.pool, rollout, phase).await?;
        assert_eq!(
            issue_rolling(&db.pool, &target, Queue::Wake).await?,
            Issuance::Refused(Refusal::NotIssuing),
            "{phase}"
        );
        assert_eq!(effects(&db.pool, rollout, node).await?, Effects::NONE);
        assert_eq!(lease_of(&db.pool, rollout, node).await?, leased);
    }

    set_phase(&db.pool, rollout, "rolling").await?;
    let outcome = issue_rolling(&db.pool, &target, Queue::ThenBlocksRelease).await;
    assert!(outcome.is_err(), "{outcome:?}");
    assert_eq!(effects(&db.pool, rollout, node).await?, Effects::NONE);
    assert_eq!(lease_of(&db.pool, rollout, node).await?, leased);

    // The issuance holds the header while it waits on its node's trigger
    // row, and a pause waits behind it.
    enqueue_triggers(&db.pool, [node], ReconcileReason::NodeUpdated).await?;
    let locker = hold_trigger(&db.pool, node).await?;
    let (pool, leased_target) = (db.pool.clone(), target.clone());
    let issuing =
        tokio::spawn(async move { issue_rolling(&pool, &leased_target, Queue::Wake).await });
    wait_for_lock_waiters(&db.pool, 1).await?;
    let pool = db.pool.clone();
    let pausing = tokio::spawn(async move { set_phase(&pool, rollout, "paused").await });
    wait_for_lock_waiters(&db.pool, 2).await?;
    locker.commit().await?;
    let Issuance::Issued(stamp) = issuing.await?? else {
        panic!("the rolling target wasn't issued");
    };
    pausing.await??;
    let issued = effects(&db.pool, rollout, node).await?;
    assert_eq!(
        issued.assignment,
        Some((1, revision_of(&db.pool, rollout).await?))
    );
    assert_eq!(
        issued.stamp,
        Some((Some(1), Some(stamp.issued_at), stamp.next_check_at))
    );
    assert!(issued.trigger.is_some(), "no wakeup");
    assert_eq!(
        lease_of(&db.pool, rollout, node).await?,
        ("pending".to_owned(), None, None, 0)
    );
    Ok(())
}
