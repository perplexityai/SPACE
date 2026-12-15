//! Creators that could conflict, racing.

use std::time::Duration;

use sqlx::PgPool;

use super::*;

/// Sessions on this test database waiting for a lock.
async fn lock_waiters(pool: &PgPool) -> TestResult<i64> {
    Ok(sqlx::query_scalar::<_, i64>(sql!(
        "SELECT count(*)
         FROM pg_stat_activity
         WHERE datname = current_database()
           AND wait_event_type = 'Lock'"
    ))
    .fetch_one(pool)
    .await?)
}

/// Wait, for at most ten seconds, until `count` sessions wait for a lock:
/// the point at which a racing create is known to be blocked rather than
/// not started yet.
async fn wait_for_lock_waiters(pool: &PgPool, count: i64) -> TestResult {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while lock_waiters(pool).await? < count {
        assert!(
            tokio::time::Instant::now() < deadline,
            "{count} sessions didn't start waiting for a lock"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    Ok(())
}

/// Make every campaign insert wait, after it's written and inside its own
/// transaction, while a gate transaction holds `test/gate`.
async fn install_gate(pool: &PgPool) -> TestResult {
    sqlx::raw_sql(sql!(
        "CREATE FUNCTION wait_at_gate() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             PERFORM pg_advisory_xact_lock_shared(hashtextextended('test/gate', 0));
             RETURN NULL;
         END $$;
         CREATE TRIGGER gate_creates AFTER INSERT ON rollout_campaigns
             FOR EACH ROW EXECUTE FUNCTION wait_at_gate()"
    ))
    .execute(pool)
    .await?;
    Ok(())
}

async fn close_gate(pool: &PgPool) -> TestResult<sqlx::Transaction<'static, sqlx::Postgres>> {
    let mut gate = pool.begin().await?;
    sqlx::query(sql!(
        "SELECT pg_advisory_xact_lock(hashtextextended('test/gate', 0))"
    ))
    .execute(&mut *gate)
    .await?;
    Ok(gate)
}

#[tokio::test(flavor = "current_thread")]
async fn of_two_racing_creators_that_conflict_one_succeeds() -> TestResult {
    let Some(fixture) = pplx_space_db_test_fixtures::try_pg_test_db_with_max_connections(5).await?
    else {
        return Ok(());
    };
    install_gate(&fixture.pool).await?;
    let mut other_node_source = nodes_campaign();
    other_node_source.from_ref = "release-z".to_owned();
    // A node rollout off another source still conflicts (one per kind); a
    // template campaign off the same source conflicts (one per source).
    let races = [
        (nodes_campaign(), other_node_source),
        (
            runtime_campaign(CampaignKind::Templates),
            runtime_campaign(CampaignKind::Templates),
        ),
    ];
    for (first, second) in races {
        // The first create stops after its insert, holding its transaction
        // open while the second runs.
        let gate = close_gate(&fixture.pool).await?;
        let start = |campaign: NewCampaign| {
            let db = Db::from(fixture.pool.clone());
            tokio::spawn(async move { create_campaign(&db, &campaign).await })
        };
        let first = start(first);
        wait_for_lock_waiters(&fixture.pool, 1).await?;
        // Without the creators' lock, the second wouldn't see the first's
        // uncommitted row and would insert too.
        let second = start(second);
        wait_for_lock_waiters(&fixture.pool, 2).await?;
        gate.commit().await?;
        let first = first.await??;
        let second = second.await?;
        assert!(
            matches!(&second, Err(CreateCampaignError::AlreadyUnfinished(id)) if *id == first),
            "the second waited for the first and then saw it: {second:?}"
        );
    }
    Ok(())
}
