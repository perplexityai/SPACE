use std::time::{Duration, Instant};

use pplx_space_accounts::{OrgId, SandboxOwnerSource, UserId};
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, pg_test_db};
use pplx_space_postgres_pool::{Db, DbError, DbErrorKind, Executor};
use pplx_space_public_api::limits::MAX_VOLUME_MIB;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use time::OffsetDateTime;
use uuid::Uuid;

use crate::{
    InsertVolumeError, LiveVolume, LockedVolume, NewVolume, VolumeRows, count_expired_volumes,
    delete_volume, insert_volume, lock_volume_owner, org_volume_rows, prune_expired_volumes,
    user_volume_rows, volume_by_id,
};

type StoredVolume = (
    Uuid,
    Uuid,
    Uuid,
    Option<Uuid>,
    Option<String>,
    i64,
    OffsetDateTime,
);

fn volume(limit_mib: i64) -> NewVolume<'static> {
    NewVolume {
        id: Uuid::now_v7(),
        org_id: OrgId::from_uuid(SEED_ORG_ID),
        user_id: UserId::from_uuid(SEED_USER_ID),
        tenant_id: None,
        created_by: None,
        limit_mib,
    }
}

fn database_error(error: InsertVolumeError) -> DbError {
    match error {
        InsertVolumeError::Database(error) => error,
        InsertVolumeError::LimitOutOfRange { .. } => panic!("{error}"),
    }
}

async fn stored(pool: &sqlx::PgPool, id: Uuid) -> TestResult<StoredVolume> {
    Ok(sqlx::query_as(sql!(
        "SELECT id, org_id, user_id, tenant_id, created_by, limit_mib, created_at
         FROM volumes WHERE id = $1"
    ))
    .bind(id)
    .fetch_one(pool)
    .await?)
}

/// Each column holds the field of its name, and the two optional ones hold
/// NULL when the field is `None`. The returned time is the stored one.
#[tokio::test]
async fn insert_volume_stores_every_field() -> TestResult {
    let db = pg_test_db().await?;
    let tenant = Uuid::now_v7();
    let tagged = NewVolume {
        tenant_id: Some(tenant),
        created_by: Some("subject-7"),
        ..volume(51_200)
    };
    let created_at = insert_volume(&db.pool, &tagged).await?;
    assert_eq!(
        stored(&db.pool, tagged.id).await?,
        (
            tagged.id,
            SEED_ORG_ID,
            SEED_USER_ID,
            Some(tenant),
            Some("subject-7".to_owned()),
            51_200,
            created_at,
        )
    );

    let plain = volume(1);
    let created_at = insert_volume(&db.pool, &plain).await?;
    assert_eq!(
        stored(&db.pool, plain.id).await?,
        (
            plain.id,
            SEED_ORG_ID,
            SEED_USER_ID,
            None,
            None,
            1,
            created_at
        )
    );
    Ok(())
}

/// The table has no CHECK on `limit_mib`, so the verb keeps the range
/// `1..=MAX_VOLUME_MIB`. It names a limit outside it, stores the two bounds,
/// and refuses before any statement: on a closed pool an insert in range
/// fails in the database and one out of range is still `LimitOutOfRange`.
#[tokio::test]
async fn insert_volume_refuses_a_limit_outside_1_to_max_volume_mib() -> TestResult {
    let db = pg_test_db().await?;
    let max = i64::try_from(MAX_VOLUME_MIB)?;
    assert_eq!(max, 524_288);
    for limit_mib in [0, -1, max + 1, i64::MAX] {
        let refused = insert_volume(&db.pool, &volume(limit_mib)).await;
        assert!(
            matches!(
                refused,
                Err(InsertVolumeError::LimitOutOfRange { limit_mib: named }) if named == limit_mib
            ),
            "{limit_mib} MiB: {refused:?}"
        );
    }
    insert_volume(&db.pool, &volume(1)).await?;
    insert_volume(&db.pool, &volume(max)).await?;
    let sizes: Vec<i64> = sqlx::query_scalar(sql!("SELECT limit_mib FROM volumes ORDER BY 1"))
        .fetch_all(&db.pool)
        .await?;
    assert_eq!(sizes, [1, max]);

    db.pool.close().await;
    let in_range = insert_volume(&db.pool, &volume(1)).await;
    assert!(
        matches!(in_range, Err(InsertVolumeError::Database(_))),
        "{in_range:?}"
    );
    let out_of_range = insert_volume(&db.pool, &volume(0)).await;
    assert!(
        matches!(
            out_of_range,
            Err(InsertVolumeError::LimitOutOfRange { limit_mib: 0 })
        ),
        "{out_of_range:?}"
    );
    Ok(())
}

async fn insert_org_with_user(pool: &sqlx::PgPool, org_id: Uuid, user_id: Uuid) -> TestResult {
    sqlx::query(sql!(
        "INSERT INTO organizations (id, name, slug) VALUES ($1, 'bind placement test', $2)"
    ))
    .bind(org_id)
    .bind(format!("bind-test-{org_id}"))
    .execute(pool)
    .await?;
    insert_user(pool, org_id, user_id).await
}

async fn insert_user(pool: &sqlx::PgPool, org_id: Uuid, user_id: Uuid) -> TestResult {
    sqlx::query(sql!(
        "INSERT INTO users (id, email, password_hash, display_name, org_id, role)
         VALUES ($1, $2, 'unused', 'bind placement test', $3, 'member')"
    ))
    .bind(user_id)
    .bind(format!("bind-test-{user_id}@example.com"))
    .bind(org_id)
    .execute(pool)
    .await?;
    Ok(())
}

/// The org and the user land in their own columns even when each id
/// also exists in the other table, so a swapped or duplicated bind passes the
/// foreign keys and is caught only by the stored values.
#[tokio::test]
async fn insert_volume_keeps_org_and_user_apart_when_both_ids_exist_in_both_tables() -> TestResult {
    let db = pg_test_db().await?;
    let (a, b) = (Uuid::now_v7(), Uuid::now_v7());
    // Org a has user b; org b has user a. Every id is both an org and a user.
    insert_org_with_user(&db.pool, a, b).await?;
    insert_org_with_user(&db.pool, b, a).await?;
    let new = NewVolume {
        org_id: OrgId::from_uuid(a),
        user_id: UserId::from_uuid(b),
        ..volume(7)
    };
    let created_at = insert_volume(&db.pool, &new).await?;
    assert_eq!(
        stored(&db.pool, new.id).await?,
        (new.id, a, b, None, None, 7, created_at)
    );
    Ok(())
}

/// A second insert with the same id is refused as a unique violation on
/// the primary key, and the first row is unchanged.
#[tokio::test]
async fn insert_volume_refuses_a_duplicate_id() -> TestResult {
    let db = pg_test_db().await?;
    let first = volume(10);
    let created_at = insert_volume(&db.pool, &first).await?;
    let error = insert_volume(
        &db.pool,
        &NewVolume {
            limit_mib: 20,
            ..first
        },
    )
    .await
    .expect_err("a duplicate id was stored");
    let error = database_error(error);
    assert_eq!(error.kind(), DbErrorKind::UniqueViolation, "{error}");
    assert_eq!(error.constraint(), Some("volumes_pkey"));
    assert_eq!(
        stored(&db.pool, first.id).await?,
        (
            first.id,
            SEED_ORG_ID,
            SEED_USER_ID,
            None,
            None,
            10,
            created_at
        )
    );
    Ok(())
}

/// An org or a user that doesn't exist fails its own foreign key, and
/// nothing is stored.
#[tokio::test]
async fn insert_volume_refuses_an_unknown_org_or_user() -> TestResult {
    let db = pg_test_db().await?;
    let unknown_org = NewVolume {
        org_id: OrgId::from_uuid(Uuid::now_v7()),
        ..volume(1)
    };
    let unknown_user = NewVolume {
        user_id: UserId::from_uuid(Uuid::now_v7()),
        ..volume(1)
    };
    for (new, constraint) in [
        (unknown_org, "volumes_org_id_fkey"),
        (unknown_user, "volumes_user_id_fkey"),
    ] {
        let error = insert_volume(&db.pool, &new)
            .await
            .expect_err("a volume with an unknown owner was stored");
        let error = database_error(error);
        assert_eq!(error.kind(), DbErrorKind::ForeignKeyViolation, "{error}");
        assert_eq!(error.constraint(), Some(constraint));
    }
    let count: i64 = sqlx::query_scalar(sql!("SELECT count(*) FROM volumes"))
        .fetch_one(&db.pool)
        .await?;
    assert_eq!(count, 0);
    Ok(())
}

const HOUR: i64 = 60 * 60;

fn id(n: u128) -> Uuid {
    Uuid::from_u128(n)
}

/// Insert volume `id` of the seed user in the seed org. Its `created_at` is
/// the database's `now()`, so it is live until [`backdate`] moves it.
async fn insert(executor: impl Executor<'_>, id: Uuid) -> TestResult {
    insert_for(executor, id, SEED_ORG_ID, SEED_USER_ID).await
}

/// [`insert`], for a volume of `user_id` in `org_id`.
async fn insert_for(
    executor: impl Executor<'_>,
    id: Uuid,
    org_id: Uuid,
    user_id: Uuid,
) -> TestResult {
    let new = NewVolume {
        id,
        org_id: OrgId::from_uuid(org_id),
        user_id: UserId::from_uuid(user_id),
        ..volume(1)
    };
    insert_volume(executor, &new).await?;
    Ok(())
}

/// Give `ids` one `created_at`, by the database clock: `past_expiry_secs`
/// seconds before the instant that is 720 hours before `now()`. With 0 the
/// rows are exactly 720 hours old, with a positive value they are older, and
/// with a negative value they are that many seconds short of 720 hours.
async fn backdate(executor: impl Executor<'_>, ids: &[Uuid], past_expiry_secs: i64) -> TestResult {
    sqlx::query(sql!(
        "UPDATE volumes
            SET created_at = now() - INTERVAL '720 hours' - ($2::BIGINT * INTERVAL '1 second')
          WHERE id = ANY($1)"
    ))
    .bind(ids)
    .bind(past_expiry_secs)
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}

/// The ids of the rows in the table, lowest first.
async fn volume_ids(executor: impl Executor<'_>) -> TestResult<Vec<Uuid>> {
    let ids = sqlx::query_scalar(sql!("SELECT id FROM volumes ORDER BY id"))
        .fetch_all(executor.into_sqlx())
        .await?;
    Ok(ids)
}

/// One expiry rule: the production file reads the database clock in one
/// place, the expiry predicate. A statement that judged a row's age by a
/// rule of its own would read the clock a second time.
#[test]
fn the_store_has_one_expiry_rule() {
    const CLOCKS: [&str; 4] = [
        "now()",
        "clock_timestamp",
        "current_timestamp",
        "statement_timestamp",
    ];
    let mut clock_reads = 0;
    for line in include_str!("lib.rs").lines() {
        if line.trim_start().starts_with("//") {
            continue;
        }
        let line = line.to_ascii_lowercase();
        for clock in CLOCKS {
            clock_reads += line.matches(clock).count();
        }
    }
    assert_eq!(clock_reads, 1);
}

/// A volume is live one second before it is 720 hours old, and expired when
/// it is exactly 720 hours old and after. Every verb draws that line in the
/// same place, and a pass deletes exactly the rows that the owner reads
/// called expired.
///
/// One transaction seeds the rows and calls the verbs, so they all judge by
/// one `now()` and the wall clock can't carry a row across the line.
#[tokio::test]
async fn every_verb_expires_a_volume_at_exactly_720_hours() -> TestResult {
    let db = pg_test_db().await?;
    assert_eq!(crate::VOLUME_LIFETIME, Duration::from_secs(720 * 60 * 60));
    // (volume, its org, its user, seconds past 720 hours, the owner reads
    // before the pass, the owner reads after it). Each volume has an org and
    // a user of its own, so each owner read is of one row.
    let cases = [
        (
            id(1),
            id(101),
            id(201),
            -1,
            VolumeRows::Live,
            VolumeRows::Live,
        ),
        (
            id(2),
            id(102),
            id(202),
            0,
            VolumeRows::ExpiredOnly,
            VolumeRows::None,
        ),
        (
            id(3),
            id(103),
            id(203),
            1,
            VolumeRows::ExpiredOnly,
            VolumeRows::None,
        ),
    ];
    for (_, org, user, ..) in cases {
        insert_org_with_user(&db.pool, org, user).await?;
    }

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    for (volume, org, user, past_expiry_secs, ..) in cases {
        insert_for(&mut tx, volume, org, user).await?;
        backdate(&mut tx, &[volume], past_expiry_secs).await?;
    }
    let mut expired_by_the_reads = Vec::new();
    for (volume, org, user, _, before, _) in cases {
        let by_user = user_volume_rows(&mut tx, UserId::from_uuid(user)).await?;
        let by_org = org_volume_rows(&mut tx, OrgId::from_uuid(org)).await?;
        assert_eq!((by_user, by_org), (before, before), "volume {volume}");
        let by_id = volume_by_id(&mut tx, OrgId::from_uuid(org), volume).await?;
        assert_eq!(
            by_id.is_some(),
            before == VolumeRows::Live,
            "volume {volume}"
        );
        let locked = lock_volume_owner(&mut tx, OrgId::from_uuid(org), volume).await?;
        let live = LockedVolume {
            user_id: UserId::from_uuid(user),
            free: true,
        };
        assert_eq!(
            locked,
            (before == VolumeRows::Live).then_some(live),
            "volume {volume}"
        );
        if by_user == VolumeRows::ExpiredOnly {
            expired_by_the_reads.push(volume);
        }
    }
    assert_eq!(count_expired_volumes(&mut tx).await?, 2);

    assert_eq!(prune_expired_volumes(&mut tx, 10).await?, 2);
    let left = volume_ids(&mut tx).await?;
    for (volume, ..) in cases {
        assert_eq!(
            left.contains(&volume),
            !expired_by_the_reads.contains(&volume),
            "volume {volume}"
        );
    }
    assert_eq!(left, [id(1)]);

    // Only the live row is left: no verb takes it for an expired one.
    for (volume, org, user, _, _, after) in cases {
        let by_user = user_volume_rows(&mut tx, UserId::from_uuid(user)).await?;
        let by_org = org_volume_rows(&mut tx, OrgId::from_uuid(org)).await?;
        assert_eq!((by_user, by_org), (after, after), "volume {volume}");
    }
    assert_eq!(count_expired_volumes(&mut tx).await?, 0);
    assert_eq!(prune_expired_volumes(&mut tx, 10).await?, 0);
    assert_eq!(volume_ids(&mut tx).await?, [id(1)]);
    tx.rollback().await?;
    Ok(())
}

/// A pass takes the oldest expired row first, and of two rows with one
/// `created_at` the one with the lower id. The ids run against the ages, and
/// the rows are inserted in neither order, so the sequence comes from
/// neither the id alone nor the order of the table.
#[tokio::test]
async fn prune_expired_volumes_takes_the_oldest_first_and_then_the_lower_id() -> TestResult {
    let db = pg_test_db().await?;
    for volume in [id(1), id(4), id(3), id(5), id(2)] {
        insert(&db.pool, volume).await?;
    }
    backdate(&db.pool, &[id(1)], 10 * HOUR).await?;
    // One statement, so the two rows get one `created_at`.
    backdate(&db.pool, &[id(4), id(3)], 40 * HOUR).await?;
    backdate(&db.pool, &[id(5)], 80 * HOUR).await?;
    let instants_of_the_pair: i64 = sqlx::query_scalar(sql!(
        "SELECT COUNT(DISTINCT created_at) FROM volumes WHERE id IN ($1, $2)"
    ))
    .bind(id(3))
    .bind(id(4))
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(instants_of_the_pair, 1);

    // id(5) is the oldest, id(3) and id(4) are the pair, id(1) is the
    // youngest expired row, and id(2) is live.
    for (deleted, left) in [
        (1, vec![id(1), id(2), id(3), id(4)]),
        (1, vec![id(1), id(2), id(4)]),
        (1, vec![id(1), id(2)]),
        (1, vec![id(2)]),
        (0, vec![id(2)]),
    ] {
        assert_eq!(prune_expired_volumes(&db.pool, 1).await?, deleted);
        assert_eq!(volume_ids(&db.pool).await?, left);
    }
    Ok(())
}

/// A pass deletes at most `max_records` rows, the oldest ones: none for 0,
/// and every expired row when there are fewer. A negative maximum is the
/// database's error, as for the other prune verbs, and deletes nothing.
#[tokio::test]
async fn prune_expired_volumes_deletes_at_most_max_records() -> TestResult {
    let db = pg_test_db().await?;
    let all = [id(1), id(2), id(3), id(4), id(5)];
    // id(1) is the oldest.
    for (volume, hours) in all.into_iter().zip([5, 4, 3, 2, 1]) {
        insert(&db.pool, volume).await?;
        backdate(&db.pool, &[volume], hours * HOUR).await?;
    }

    assert_eq!(prune_expired_volumes(&db.pool, 0).await?, 0);
    assert_eq!(volume_ids(&db.pool).await?, all);
    let error = prune_expired_volumes(&db.pool, -1)
        .await
        .expect_err("a pass with a negative maximum ran");
    assert_eq!(error.sqlstate(), Some("2201W"), "{error}");
    assert_eq!(volume_ids(&db.pool).await?, all);

    assert_eq!(prune_expired_volumes(&db.pool, 2).await?, 2);
    assert_eq!(volume_ids(&db.pool).await?, [id(3), id(4), id(5)]);
    assert_eq!(prune_expired_volumes(&db.pool, 100).await?, 3);
    assert!(volume_ids(&db.pool).await?.is_empty());
    Ok(())
}

/// A pass never deletes a live volume, also when its user has expired ones
/// too. That user stays `Live`. A user with only expired volumes is
/// `ExpiredOnly` before the pass and `None` after it.
#[tokio::test]
async fn prune_expired_volumes_leaves_every_live_volume() -> TestResult {
    let db = pg_test_db().await?;
    let mixed = UserId::from_uuid(SEED_USER_ID);
    let (other_org, other_user) = (id(100), id(200));
    insert_org_with_user(&db.pool, other_org, other_user).await?;
    let expired_only = UserId::from_uuid(other_user);

    // The seed user: id(1) and id(3) are expired; id(2) is new and id(4) is
    // 20 hours short of 720 hours.
    for volume in [id(1), id(2), id(3), id(4)] {
        insert(&db.pool, volume).await?;
    }
    backdate(&db.pool, &[id(1)], 50 * HOUR).await?;
    backdate(&db.pool, &[id(3)], HOUR).await?;
    backdate(&db.pool, &[id(4)], -20 * HOUR).await?;
    // The other user: both expired.
    for volume in [id(5), id(6)] {
        insert_for(&db.pool, volume, other_org, other_user).await?;
    }
    backdate(&db.pool, &[id(5), id(6)], 30 * HOUR).await?;
    assert_eq!(user_volume_rows(&db.pool, mixed).await?, VolumeRows::Live);
    assert_eq!(
        user_volume_rows(&db.pool, expired_only).await?,
        VolumeRows::ExpiredOnly
    );

    assert_eq!(prune_expired_volumes(&db.pool, 100).await?, 4);
    assert_eq!(volume_ids(&db.pool).await?, [id(2), id(4)]);
    assert_eq!(user_volume_rows(&db.pool, mixed).await?, VolumeRows::Live);
    assert_eq!(
        user_volume_rows(&db.pool, expired_only).await?,
        VolumeRows::None
    );

    assert_eq!(prune_expired_volumes(&db.pool, 100).await?, 0);
    assert_eq!(volume_ids(&db.pool).await?, [id(2), id(4)]);
    Ok(())
}

/// The org read is over the volumes of every user of the org, so it can
/// differ from the read of one of them: with one user's volume live and
/// another's expired, the org is `Live` while the second user is
/// `ExpiredOnly`, and after a pass the org is still `Live` while that user is
/// `None`. An org whose users have only expired volumes is `ExpiredOnly` and
/// then `None`, and an org without a volume is `None`.
#[tokio::test]
async fn org_volume_rows_reads_the_volumes_of_every_user_of_the_org() -> TestResult {
    let db = pg_test_db().await?;
    let (org, live_user, expired_user) = (id(100), id(201), id(202));
    insert_org_with_user(&db.pool, org, live_user).await?;
    insert_user(&db.pool, org, expired_user).await?;
    insert_for(&db.pool, id(1), org, live_user).await?;
    insert_for(&db.pool, id(2), org, expired_user).await?;
    let (stale_org, first_user, second_user) = (id(110), id(211), id(212));
    insert_org_with_user(&db.pool, stale_org, first_user).await?;
    insert_user(&db.pool, stale_org, second_user).await?;
    insert_for(&db.pool, id(3), stale_org, first_user).await?;
    insert_for(&db.pool, id(4), stale_org, second_user).await?;
    backdate(&db.pool, &[id(2), id(3), id(4)], HOUR).await?;

    let org_rows = |org: Uuid| org_volume_rows(&db.pool, OrgId::from_uuid(org));
    let user_rows = |user: Uuid| user_volume_rows(&db.pool, UserId::from_uuid(user));
    assert_eq!(org_rows(org).await?, VolumeRows::Live);
    assert_eq!(user_rows(live_user).await?, VolumeRows::Live);
    assert_eq!(user_rows(expired_user).await?, VolumeRows::ExpiredOnly);
    assert_eq!(org_rows(stale_org).await?, VolumeRows::ExpiredOnly);
    assert_eq!(org_rows(SEED_ORG_ID).await?, VolumeRows::None);

    assert_eq!(prune_expired_volumes(&db.pool, 100).await?, 3);
    assert_eq!(volume_ids(&db.pool).await?, [id(1)]);
    assert_eq!(org_rows(org).await?, VolumeRows::Live);
    assert_eq!(user_rows(live_user).await?, VolumeRows::Live);
    assert_eq!(user_rows(expired_user).await?, VolumeRows::None);
    assert_eq!(org_rows(stale_org).await?, VolumeRows::None);
    Ok(())
}

/// The count is of the expired rows still in the table: all of them before
/// a pass, and after it those that the pass did not reach. Live rows never
/// count.
#[tokio::test]
async fn count_expired_volumes_counts_the_expired_rows_a_pass_left() -> TestResult {
    let db = pg_test_db().await?;
    assert_eq!(count_expired_volumes(&db.pool).await?, 0);
    for volume in [id(1), id(2), id(3), id(4), id(5)] {
        insert(&db.pool, volume).await?;
    }
    assert_eq!(count_expired_volumes(&db.pool).await?, 0);
    backdate(&db.pool, &[id(1), id(2), id(3)], HOUR).await?;
    assert_eq!(count_expired_volumes(&db.pool).await?, 3);

    assert_eq!(prune_expired_volumes(&db.pool, 2).await?, 2);
    assert_eq!(count_expired_volumes(&db.pool).await?, 1);
    assert_eq!(prune_expired_volumes(&db.pool, 2).await?, 1);
    assert_eq!(count_expired_volumes(&db.pool).await?, 0);
    assert_eq!(volume_ids(&db.pool).await?, [id(4), id(5)]);
    Ok(())
}

/// Wait until `holder`, an open transaction or the connection of one, blocks
/// a lock request of another session: that of the task `waiter`, the only
/// other session of the test. Each poll takes 10 ms. `Err` when the task
/// ends first, and at the bound of 30 s; `what` names the task there.
async fn seen_waiting<C, T>(
    holder: &mut C,
    waiter: &tokio::task::JoinHandle<T>,
    what: &str,
) -> Result<(), String>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let blocked = sql!(
        "SELECT EXISTS (
             SELECT 1 FROM pg_locks
              WHERE NOT granted AND pg_backend_pid() = ANY(pg_blocking_pids(pid))
         )
           FROM pg_sleep(0.01)"
    );
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if waiter.is_finished() {
            return Err(format!("{what} finished without waiting for the row"));
        }
        let waiting = sqlx::query_scalar::<_, bool>(blocked);
        match waiting.fetch_one((&mut *holder).into_sqlx()).await {
            Ok(true) => return Ok(()),
            Ok(false) if Instant::now() < deadline => {}
            Ok(false) => return Err(format!("{what} was not seen waiting for the row")),
            Err(error) => return Err(error.to_string()),
        }
    }
}

/// A pass does not wait for a volume whose row another transaction holds,
/// and it does not delete that volume. Volume 1 is expired, and a
/// transaction that has changed its `created_at` is open: the pass ends
/// without waiting and deletes nothing. The transaction rolls back, the
/// volume is expired as before, and the next pass deletes it. No verb
/// changes `created_at` today, so the test does it in SQL.
#[tokio::test]
async fn prune_expired_volumes_passes_over_a_volume_that_another_transaction_holds() -> TestResult {
    let db = pg_test_db().await?;
    insert(&db.pool, id(1)).await?;
    backdate(&db.pool, &[id(1)], HOUR).await?;
    assert_eq!(count_expired_volumes(&db.pool).await?, 1);

    // The holder has one of the pool's two connections and the pass the
    // other, so the polls run on the holder's.
    let mut holder = db.pool.begin().await?;
    sqlx::query(sql!("UPDATE volumes SET created_at = now() WHERE id = $1"))
        .bind(id(1))
        .execute(&mut *holder)
        .await?;
    let pool = db.pool.clone();
    let pass = tokio::spawn(async move { prune_expired_volumes(&pool, 10).await });
    let seen = seen_waiting(&mut *holder, &pass, "the pass").await;
    // The holder ends before any assert, so a failure leaves no blocked pass.
    holder.rollback().await?;
    let deleted = pass.await.expect("pass task")?;
    assert_eq!(
        seen,
        Err("the pass finished without waiting for the row".to_owned())
    );
    assert_eq!(deleted, 0);
    assert_eq!(volume_ids(&db.pool).await?, [id(1)]);

    assert_eq!(count_expired_volumes(&db.pool).await?, 1);
    assert_eq!(prune_expired_volumes(&db.pool, 10).await?, 1);
    assert!(volume_ids(&db.pool).await?.is_empty());
    Ok(())
}

/// The issuer of every federated user of these tests.
const ISSUER: &str = "test-issuer";

/// The issuer of every federated organization of these tests. It is not
/// [`ISSUER`], so a read that takes the owner's issuer from the organization
/// row shows. No constraint of the schema makes the two columns equal.
const ORG_ISSUER: &str = "test-org-issuer";

/// Insert the organization of the upstream organization `upstream_org`, with
/// the issuer [`ORG_ISSUER`], and in it the user of the upstream subject
/// `subject`, with the issuer [`ISSUER`].
async fn insert_federated_org_with_user(
    pool: &sqlx::PgPool,
    (org_id, upstream_org): (Uuid, &str),
    (user_id, subject): (Uuid, &str),
) -> TestResult {
    sqlx::query(sql!(
        "INSERT INTO organizations (id, name, slug, owner_source, upstream_issuer, upstream_org_id)
         VALUES ($1, 'federated test', $2, 'federated_identity', $3, $4)"
    ))
    .bind(org_id)
    .bind(format!("federated-test-{org_id}"))
    .bind(ORG_ISSUER)
    .bind(upstream_org)
    .execute(pool)
    .await?;
    insert_federated_user(pool, org_id, (user_id, subject)).await
}

/// Insert the user of the upstream subject `subject` of [`ISSUER`] in `org_id`.
async fn insert_federated_user(
    pool: &sqlx::PgPool,
    org_id: Uuid,
    (user_id, subject): (Uuid, &str),
) -> TestResult {
    sqlx::query(sql!(
        "INSERT INTO users (id, email, password_hash, display_name, org_id, role,
                            owner_source, upstream_issuer, upstream_subject_id)
         VALUES ($1, $2, 'unused', 'federated test', $3, 'member',
                 'federated_identity', $4, $5)"
    ))
    .bind(user_id)
    .bind(format!("federated-test-{user_id}@example.com"))
    .bind(org_id)
    .bind(ISSUER)
    .bind(subject)
    .execute(pool)
    .await?;
    Ok(())
}

/// What [`volume_by_id`] reads of the owner of a live volume: the source, the
/// issuer, the subject and the upstream organization.
async fn owner_of(
    pool: &sqlx::PgPool,
    org_id: Uuid,
    volume: Uuid,
) -> TestResult<(SandboxOwnerSource, [Option<String>; 3])> {
    let read = volume_by_id(pool, OrgId::from_uuid(org_id), volume).await?;
    let read = read.expect("a live volume");
    let upstream = [
        read.upstream_issuer,
        read.upstream_subject_id,
        read.upstream_org_id,
    ];
    Ok((read.owner_source, upstream))
}

fn some(text: &str) -> Option<String> {
    Some(text.to_owned())
}

/// The identity of a federated owner is of two rows: the issuer and the
/// subject are the user's, and the upstream organization is the
/// organization's. Two owners share one organization and a third is in
/// another, so a volume that read another user's subject, or another
/// organization's id, shows. Each organization has an issuer that its users
/// do not have, so a volume that read the organization's issuer shows too.
/// The first volume has every field set.
#[tokio::test]
async fn volume_by_id_joins_a_federated_owner_from_its_user_and_its_organization() -> TestResult {
    let db = pg_test_db().await?;
    let (org, other_org) = (id(100), id(110));
    insert_federated_org_with_user(&db.pool, (org, "upstream-a"), (id(201), "subject-1")).await?;
    insert_federated_user(&db.pool, org, (id(202), "subject-2")).await?;
    insert_federated_org_with_user(&db.pool, (other_org, "upstream-b"), (id(211), "subject-3"))
        .await?;
    let tenant = Uuid::now_v7();
    let tagged = NewVolume {
        id: id(1),
        org_id: OrgId::from_uuid(org),
        user_id: UserId::from_uuid(id(201)),
        tenant_id: Some(tenant),
        created_by: Some("subject-1"),
        limit_mib: 51_200,
    };
    let created_at = insert_volume(&db.pool, &tagged).await?;
    insert_for(&db.pool, id(2), org, id(202)).await?;
    insert_for(&db.pool, id(3), other_org, id(211)).await?;

    assert_eq!(
        volume_by_id(&db.pool, tagged.org_id, tagged.id).await?,
        Some(LiveVolume {
            id: tagged.id,
            org_id: tagged.org_id,
            user_id: tagged.user_id,
            tenant_id: Some(tenant),
            created_by: some("subject-1"),
            limit_mib: 51_200,
            created_at,
            owner_source: SandboxOwnerSource::FederatedIdentity,
            upstream_issuer: some(ISSUER),
            upstream_subject_id: some("subject-1"),
            upstream_org_id: some("upstream-a"),
        })
    );
    let federated = |subject, upstream_org| {
        let upstream = [some(ISSUER), some(subject), some(upstream_org)];
        (SandboxOwnerSource::FederatedIdentity, upstream)
    };
    assert_eq!(
        owner_of(&db.pool, org, id(2)).await?,
        federated("subject-2", "upstream-a")
    );
    assert_eq!(
        owner_of(&db.pool, other_org, id(3)).await?,
        federated("subject-3", "upstream-b")
    );
    Ok(())
}

/// A local owner has no issuer and no subject. That holds in a federated
/// organization too, where only the upstream organization is set: the source
/// is the user's and not the organization's. The federated user of the same
/// organization is the control, so only the owner differs.
#[tokio::test]
async fn volume_by_id_reads_a_local_owner_without_an_issuer_or_a_subject() -> TestResult {
    let db = pg_test_db().await?;
    insert(&db.pool, id(1)).await?;
    assert_eq!(
        owner_of(&db.pool, SEED_ORG_ID, id(1)).await?,
        (SandboxOwnerSource::Local, [None, None, None])
    );

    let org = id(100);
    insert_federated_org_with_user(&db.pool, (org, "upstream-a"), (id(201), "subject-1")).await?;
    insert_user(&db.pool, org, id(202)).await?;
    insert_for(&db.pool, id(2), org, id(202)).await?;
    insert_for(&db.pool, id(3), org, id(201)).await?;
    assert_eq!(
        owner_of(&db.pool, org, id(2)).await?,
        (SandboxOwnerSource::Local, [None, None, some("upstream-a")])
    );
    assert_eq!(
        owner_of(&db.pool, org, id(3)).await?,
        (
            SandboxOwnerSource::FederatedIdentity,
            [some(ISSUER), some("subject-1"), some("upstream-a")]
        )
    );
    Ok(())
}

/// A volume is read with its own organization only. Each of two
/// organizations has one volume: each reads its own and not the other's, so
/// neither the id alone nor the organization alone finds a row. An id that no
/// row has reads nothing.
#[tokio::test]
async fn volume_by_id_is_none_for_another_organization_and_for_an_unknown_id() -> TestResult {
    let db = pg_test_db().await?;
    let other_org = id(100);
    insert_org_with_user(&db.pool, other_org, id(201)).await?;
    insert(&db.pool, id(1)).await?;
    insert_for(&db.pool, id(2), other_org, id(201)).await?;

    for (org, volume, found) in [
        (SEED_ORG_ID, id(1), true),
        (other_org, id(2), true),
        (SEED_ORG_ID, id(2), false),
        (other_org, id(1), false),
        (SEED_ORG_ID, id(9), false),
    ] {
        let read = volume_by_id(&db.pool, OrgId::from_uuid(org), volume).await?;
        let read = read.map(|read| (read.org_id.as_uuid(), read.id));
        assert_eq!(read, found.then_some((org, volume)), "{org} {volume}");
    }
    Ok(())
}

/// A volume whose user is not a user of the volume's organization reads as
/// `None`. The table has two separate foreign keys and does not make the two
/// agree, so such a row can exist. Each of two organizations has a user of
/// one issuer and one subject, and `org` has two volumes: the first of its
/// own user, the second of the user of `other_org`. The first reads in `org`
/// with its user's subject and the upstream id of `org`. The second reads as
/// `None` in `org` and in `other_org`.
#[tokio::test]
async fn volume_by_id_is_none_when_the_user_of_the_row_is_of_another_organization() -> TestResult {
    let db = pg_test_db().await?;
    let (org, other_org) = (id(100), id(110));
    insert_federated_org_with_user(&db.pool, (org, "upstream-a"), (id(201), "subject-1")).await?;
    insert_federated_org_with_user(&db.pool, (other_org, "upstream-b"), (id(211), "subject-1"))
        .await?;
    insert_for(&db.pool, id(1), org, id(201)).await?;
    insert_for(&db.pool, id(2), org, id(211)).await?;

    let upstream = [some(ISSUER), some("subject-1"), some("upstream-a")];
    assert_eq!(
        owner_of(&db.pool, org, id(1)).await?,
        (SandboxOwnerSource::FederatedIdentity, upstream)
    );
    for reader in [org, other_org] {
        let read = volume_by_id(&db.pool, OrgId::from_uuid(reader), id(2)).await?;
        assert_eq!(read, None, "{reader}");
    }
    Ok(())
}

/// A `users` row whose `owner_source` is not one of the two that the enum has
/// is not read as a volume: the read is an error of kind `Decode`. The schema
/// refuses such a row, so the test drops the two `CHECK`s of `users` that
/// name the column, in its own database. The volume of the seed user is the
/// control: it still reads.
#[tokio::test]
async fn volume_by_id_is_a_decode_error_when_the_owner_source_is_not_one_the_enum_has() -> TestResult
{
    let db = pg_test_db().await?;
    sqlx::query(sql!(
        "ALTER TABLE users
           DROP CONSTRAINT users_owner_source_check,
           DROP CONSTRAINT users_owner_identity_shape_check"
    ))
    .execute(&db.pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO users (id, email, password_hash, display_name, org_id, role, owner_source)
         VALUES ($1, 'other-source@example.com', 'unused', 'other source', $2, 'member', 'other')"
    ))
    .bind(id(201))
    .bind(SEED_ORG_ID)
    .execute(&db.pool)
    .await?;
    insert(&db.pool, id(1)).await?;
    insert_for(&db.pool, id(2), SEED_ORG_ID, id(201)).await?;

    let org = OrgId::from_uuid(SEED_ORG_ID);
    assert!(volume_by_id(&db.pool, org, id(1)).await?.is_some());
    let error = volume_by_id(&db.pool, org, id(2))
        .await
        .expect_err("a volume of a user with an owner source the enum does not have was read");
    assert_eq!(error.kind(), DbErrorKind::Decode, "{error}");
    Ok(())
}

/// A volume id that no organization or user has: a delete with its values mixed up fails.
fn vol(n: u128) -> Uuid {
    id(1000 + n)
}

/// A delete removes the row that has the id and the organization, and
/// reports that it did.
#[tokio::test]
async fn delete_volume_removes_the_row_and_reports_it() -> TestResult {
    let db = pg_test_db().await?;
    let org = OrgId::from_uuid(SEED_ORG_ID);
    insert(&db.pool, vol(1)).await?;
    assert!(volume_by_id(&db.pool, org, vol(1)).await?.is_some());

    assert!(delete_volume(&db.pool, org, vol(1)).await?);
    assert!(volume_ids(&db.pool).await?.is_empty());
    assert_eq!(volume_by_id(&db.pool, org, vol(1)).await?, None);
    Ok(())
}

/// A second delete of the same volume reports that it removed nothing, as
/// does the delete of an id that no row has. Neither removes another row.
#[tokio::test]
async fn delete_volume_reports_nothing_removed_on_a_second_call() -> TestResult {
    let db = pg_test_db().await?;
    let org = OrgId::from_uuid(SEED_ORG_ID);
    insert(&db.pool, vol(1)).await?;
    insert(&db.pool, vol(2)).await?;

    assert!(delete_volume(&db.pool, org, vol(1)).await?);
    assert!(!delete_volume(&db.pool, org, vol(1)).await?);
    assert!(!delete_volume(&db.pool, org, vol(9)).await?);
    assert_eq!(volume_ids(&db.pool).await?, [vol(2)]);
    Ok(())
}

/// A delete needs the id and the organization of the row. Each of two
/// organizations has one volume. Neither removes the other's, and both rows
/// are still there afterwards. Then each removes its own.
#[tokio::test]
async fn delete_volume_leaves_the_row_of_another_organization() -> TestResult {
    let db = pg_test_db().await?;
    let other_org = id(100);
    insert_org_with_user(&db.pool, other_org, id(201)).await?;
    insert(&db.pool, vol(1)).await?;
    insert_for(&db.pool, vol(2), other_org, id(201)).await?;

    for (org, volume) in [(SEED_ORG_ID, vol(2)), (other_org, vol(1))] {
        let deleted = delete_volume(&db.pool, OrgId::from_uuid(org), volume).await?;
        assert!(!deleted, "{org} {volume}");
    }
    assert_eq!(volume_ids(&db.pool).await?, [vol(1), vol(2)]);

    for (org, volume) in [(SEED_ORG_ID, vol(1)), (other_org, vol(2))] {
        let deleted = delete_volume(&db.pool, OrgId::from_uuid(org), volume).await?;
        assert!(deleted, "{org} {volume}");
    }
    assert!(volume_ids(&db.pool).await?.is_empty());
    Ok(())
}

/// Give `volume` a `created_at` that is `past_expiry_micros` microseconds
/// before the instant that is 720 hours before the database's `now()`. A
/// microsecond is the resolution of the column.
async fn backdate_micros(
    executor: impl Executor<'_>,
    volume: Uuid,
    past_expiry_micros: i64,
) -> TestResult {
    sqlx::query(sql!(
        "UPDATE volumes
            SET created_at = now() - INTERVAL '720 hours'
                             - ($2::BIGINT * INTERVAL '1 microsecond')
          WHERE id = $1"
    ))
    .bind(volume)
    .bind(past_expiry_micros)
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}

/// A delete does not remove an expired volume, and it draws the line where
/// [`volume_by_id`] draws it, to the microsecond. It removes a volume that
/// is one microsecond short of 720 hours. It leaves one that is exactly 720
/// hours old and one that is a microsecond older, and the pass deletes those
/// two.
///
/// One transaction seeds the rows and calls the verbs, so they all judge by
/// one `now()`. The test does not sleep and does not read the wall clock.
#[tokio::test]
async fn delete_volume_leaves_a_volume_that_is_exactly_720_hours_old() -> TestResult {
    let db = pg_test_db().await?;
    let org = OrgId::from_uuid(SEED_ORG_ID);
    // (volume, microseconds past 720 hours, whether it is live).
    let cases = [(vol(1), -1, true), (vol(2), 0, false), (vol(3), 1, false)];

    let mut tx = db.pool.begin().await?;
    for (volume, past_expiry_micros, _) in cases {
        insert(&mut *tx, volume).await?;
        backdate_micros(&mut *tx, volume, past_expiry_micros).await?;
    }
    for (volume, _, live) in cases {
        let read = volume_by_id(&mut *tx, org, volume).await?;
        assert_eq!(read.is_some(), live, "volume {volume}");
        let deleted = delete_volume(&mut *tx, org, volume).await?;
        assert_eq!(deleted, live, "volume {volume}");
    }
    assert_eq!(volume_ids(&mut *tx).await?, [vol(2), vol(3)]);
    assert_eq!(count_expired_volumes(&mut *tx).await?, 2);
    assert_eq!(prune_expired_volumes(&mut *tx, 10).await?, 2);
    assert!(volume_ids(&mut *tx).await?.is_empty());
    tx.rollback().await?;
    Ok(())
}

/// A delete removes one row. The organization has three volumes, two of one
/// user and one of another. The delete of one leaves the other two: the
/// table goes from three rows to two, and every column of the two is as it
/// was.
#[tokio::test]
async fn delete_volume_leaves_the_other_volumes_of_the_organization() -> TestResult {
    let db = pg_test_db().await?;
    insert_user(&db.pool, SEED_ORG_ID, id(201)).await?;
    insert(&db.pool, vol(1)).await?;
    insert(&db.pool, vol(2)).await?;
    insert_for(&db.pool, vol(3), SEED_ORG_ID, id(201)).await?;
    let before = [
        stored(&db.pool, vol(1)).await?,
        stored(&db.pool, vol(3)).await?,
    ];
    assert_eq!(volume_ids(&db.pool).await?.len(), 3);

    assert!(delete_volume(&db.pool, OrgId::from_uuid(SEED_ORG_ID), vol(2)).await?);
    assert_eq!(volume_ids(&db.pool).await?, [vol(1), vol(3)]);
    let after = [
        stored(&db.pool, vol(1)).await?,
        stored(&db.pool, vol(3)).await?,
    ];
    assert_eq!(after, before);
    Ok(())
}

/// The lock reads the owner of the row that has the id and the
/// organization. With the organization of another row, and with an id that
/// no row has, it reads nothing, as [`delete_volume`] deletes nothing there.
/// For an expired row:
/// [`every_verb_expires_a_volume_at_exactly_720_hours`]. For a volume that
/// is not free:
/// [`lock_volume_owner_reads_a_row_that_is_not_available_as_not_free`].
#[tokio::test]
async fn lock_volume_owner_reads_the_user_of_the_row_of_the_organization() -> TestResult {
    let db = pg_test_db().await?;
    let seed_org = OrgId::from_uuid(SEED_ORG_ID);
    let (org, user) = (id(101), id(201));
    insert_org_with_user(&db.pool, org, user).await?;
    insert(&db.pool, vol(1)).await?;
    insert_for(&db.pool, vol(2), org, user).await?;
    let org = OrgId::from_uuid(org);

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    for (org, volume, owner) in [
        (seed_org, vol(1), Some(UserId::from_uuid(SEED_USER_ID))),
        (org, vol(2), Some(UserId::from_uuid(user))),
        (seed_org, vol(2), None),
        (org, vol(1), None),
        (seed_org, vol(9), None),
    ] {
        let locked = lock_volume_owner(&mut tx, org, volume).await?;
        let owner = owner.map(|user_id| LockedVolume {
            user_id,
            free: true,
        });
        assert_eq!(locked, owner, "{org:?} {volume}");
    }
    tx.rollback().await?;
    Ok(())
}

/// Insert the row of the sandbox that the tests of the lock bind a volume to
/// and mount it in. A bound volume names a sandbox that has its row.
async fn insert_the_bound_sandbox(pool: &sqlx::PgPool) -> TestResult {
    crate::in_use_tests::insert_sandbox(pool, id(900), SEED_ORG_ID, SEED_USER_ID).await
}

/// Give `volume` the bind state `state`, with a sandbox and, for
/// `failed_bound`, a failure reason, as the two CHECK constraints of the
/// table ask. `available` takes the sandbox and the reason away. No verb
/// changes `bind_state` today, so the tests do it in SQL.
async fn set_bind_state(executor: impl Executor<'_>, volume: Uuid, state: &str) -> TestResult {
    let sandbox = (state != "available").then(|| id(900));
    let reason = (state == "failed_bound").then_some("mount_failed");
    let update = sqlx::query(sql!(
        "UPDATE volumes SET bind_state = $2, bound_sandbox_id = $3, failure_reason = $4
          WHERE id = $1"
    ));
    let update = update.bind(volume).bind(state).bind(sandbox).bind(reason);
    let done = update.execute(executor.into_sqlx()).await?;
    assert_eq!(done.rows_affected(), 1);
    Ok(())
}

/// The lock reads whether the volume is free. To the database a volume is
/// `available` or it is not: a row with any other word, here the three that
/// the API has and one that it does not have, with the sandbox that the
/// table asks for such a row, reads as not free. The lock returns such a
/// row with its owner and holds it, so the caller can tell a volume in use
/// from one that is not there. Available again, the row reads as free. For
/// each of the three conditions alone:
/// [`lock_volume_owner_reads_free_only_when_each_of_the_three_holds`].
#[tokio::test]
async fn lock_volume_owner_reads_a_row_that_is_not_available_as_not_free() -> TestResult {
    let db = pg_test_db().await?;
    insert_the_bound_sandbox(&db.pool).await?;
    let org = OrgId::from_uuid(SEED_ORG_ID);
    let user_id = UserId::from_uuid(SEED_USER_ID);
    insert(&db.pool, vol(1)).await?;
    insert(&db.pool, vol(2)).await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    for state in ["attaching", "attached", "failed_bound", "a_later_word"] {
        set_bind_state(&mut tx, vol(1), state).await?;
        let locked = lock_volume_owner(&mut tx, org, vol(1)).await?;
        let in_use = LockedVolume {
            user_id,
            free: false,
        };
        assert_eq!(locked, Some(in_use), "{state}");
        let beside = lock_volume_owner(&mut tx, org, vol(2)).await?;
        assert_eq!(beside.map(|row| row.free), Some(true), "{state}");
    }
    set_bind_state(&mut tx, vol(1), "available").await?;
    let locked = lock_volume_owner(&mut tx, org, vol(1)).await?;
    assert_eq!(locked.map(|row| row.free), Some(true));
    tx.rollback().await?;
    Ok(())
}

/// Take from the test's database the two constraints that make the three
/// facts of a volume in use agree: the CHECK that a row has a sandbox if and
/// only if its word is not `available`, and the foreign key that gives a
/// mount row the sandbox of its volume. Without them a test can set one of
/// the three alone.
async fn drop_the_constraints_of_a_bound_volume(pool: &sqlx::PgPool) -> TestResult {
    for statement in [
        sql!("ALTER TABLE volumes DROP CONSTRAINT volumes_bound_sandbox_id_check"),
        sql!(
            "ALTER TABLE volume_mounts
              DROP CONSTRAINT volume_mounts_volume_id_sandbox_id_fkey"
        ),
    ] {
        sqlx::query(statement).execute(pool).await?;
    }
    Ok(())
}

/// Insert a mount row of `volume`, a volume of the seed org, at `path` in
/// one sandbox. A sandbox has one mount at a path, so each row of a test
/// has a path of its own.
async fn insert_mount(executor: impl Executor<'_>, volume: Uuid, path: &str) -> TestResult {
    sqlx::query(sql!(
        "INSERT INTO volume_mounts (volume_id, org_id, sandbox_id, path, access, operation_id)
         VALUES ($1, $2, $3, $4, 'write', $5)"
    ))
    .bind(volume)
    .bind(SEED_ORG_ID)
    .bind(id(900))
    .bind(path)
    .bind(id(901))
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}

/// The lock reads a volume as free only when all three hold: the word is
/// `available`, the row names no sandbox, and no mount row names the volume.
/// The constraints of the tables make the three agree, so the test takes
/// two of them away and sets each of the three alone: a word that is not
/// `available`, a sandbox, a mount row. Each of those volumes is not free.
/// So is one with all three. A volume with none of them is free.
#[tokio::test]
async fn lock_volume_owner_reads_free_only_when_each_of_the_three_holds() -> TestResult {
    let db = pg_test_db().await?;
    insert_the_bound_sandbox(&db.pool).await?;
    drop_the_constraints_of_a_bound_volume(&db.pool).await?;
    let org = OrgId::from_uuid(SEED_ORG_ID);
    for n in 1..=5 {
        insert(&db.pool, vol(n)).await?;
    }
    for (statement, volumes) in [
        (
            sql!("UPDATE volumes SET bind_state = 'attached' WHERE id = ANY($1)"),
            [vol(1), vol(4)],
        ),
        (
            sql!("UPDATE volumes SET bound_sandbox_id = $2 WHERE id = ANY($1)"),
            [vol(2), vol(4)],
        ),
    ] {
        let update = sqlx::query(statement).bind(volumes.as_slice());
        let done = update.bind(id(900)).execute(&db.pool).await?;
        assert_eq!(done.rows_affected(), 2);
    }
    insert_mount(&db.pool, vol(3), "/three").await?;
    insert_mount(&db.pool, vol(4), "/four").await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    for (volume, free, what) in [
        (vol(1), false, "the word alone"),
        (vol(2), false, "the sandbox alone"),
        (vol(3), false, "a mount row alone"),
        (vol(4), false, "all three"),
        (vol(5), true, "none of the three"),
    ] {
        let locked = lock_volume_owner(&mut tx, org, volume).await?;
        assert_eq!(locked.map(|row| row.free), Some(free), "{what}");
    }
    tx.rollback().await?;
    Ok(())
}

/// The lock holds the row to the end of its transaction. A second
/// connection that gives the row another `user_id` waits for it. The
/// transaction then deletes the row and commits, and the write of the second
/// connection finds no row. No verb changes `user_id` today, so the test
/// does it in SQL.
#[tokio::test]
async fn lock_volume_owner_makes_a_write_of_a_second_connection_wait_for_its_transaction()
-> TestResult {
    let db = pg_test_db().await?;
    let org = OrgId::from_uuid(SEED_ORG_ID);
    let other = id(202);
    insert_user(&db.pool, SEED_ORG_ID, other).await?;
    insert(&db.pool, vol(1)).await?;

    // The delete has one of the pool's two connections and the writer the
    // other, so the polls run on the delete's.
    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let locked = lock_volume_owner(&mut tx, org, vol(1)).await?;
    let pool = db.pool.clone();
    let writer = tokio::spawn(async move {
        sqlx::query(sql!("UPDATE volumes SET user_id = $2 WHERE id = $1"))
            .bind(vol(1))
            .bind(other)
            .execute(&pool)
            .await
    });
    let seen = seen_waiting(&mut tx, &writer, "the writer").await;
    let deleted = delete_volume(&mut tx, org, vol(1)).await;
    // The transaction ends before any assert, so a failure leaves no blocked writer.
    tx.commit().await?;
    let written = writer.await.expect("writer task")?;
    let owner = locked.map(|row| row.user_id);
    assert_eq!(owner, Some(UserId::from_uuid(SEED_USER_ID)));
    assert_eq!(seen, Ok(()));
    assert!(deleted?);
    assert_eq!(written.rows_affected(), 0);
    assert!(volume_ids(&db.pool).await?.is_empty());
    Ok(())
}

/// The lock waits for a transaction that holds the row, and then reads the
/// row as that transaction left it. A writer gives the row another `user_id`
/// and another `bind_state` and commits while the lock waits: the lock
/// returns the new owner and the new state, not those of the row as it was
/// when the lock asked. No verb changes either column today, so the test
/// does it in SQL.
#[tokio::test]
async fn lock_volume_owner_reads_the_owner_that_a_writer_committed_while_it_waited() -> TestResult {
    let db = pg_test_db().await?;
    insert_the_bound_sandbox(&db.pool).await?;
    let org = OrgId::from_uuid(SEED_ORG_ID);
    let other = id(202);
    insert_user(&db.pool, SEED_ORG_ID, other).await?;
    insert(&db.pool, vol(1)).await?;

    // The writer has one of the pool's two connections and the lock the
    // other, so the polls run on the writer's.
    let mut writer = db.pool.begin().await?;
    sqlx::query(sql!("UPDATE volumes SET user_id = $2 WHERE id = $1"))
        .bind(vol(1))
        .bind(other)
        .execute(&mut *writer)
        .await?;
    set_bind_state(&mut *writer, vol(1), "attached").await?;
    let db_of_the_lock = Db::from(db.pool.clone());
    let lock = tokio::spawn(async move {
        let mut tx = db_of_the_lock.begin().await?;
        let locked = lock_volume_owner(&mut tx, org, vol(1)).await?;
        tx.rollback().await?;
        Ok::<_, DbError>(locked)
    });
    let seen = seen_waiting(&mut *writer, &lock, "the lock").await;
    // The writer ends before any assert, so a failure leaves no blocked lock.
    writer.commit().await?;
    let locked = lock.await.expect("lock task")?;
    assert_eq!(seen, Ok(()));
    let moved_and_bound = LockedVolume {
        user_id: UserId::from_uuid(other),
        free: false,
    };
    assert_eq!(locked, Some(moved_and_bound));
    Ok(())
}

/// The lock reads the mount rows after it has the row, not as they were when
/// it asked. A writer inserts a mount row of the volume and commits while
/// the lock waits: the insert holds a key-share lock on the volume row for
/// its foreign key, which is what the lock waits for. The lock then reads
/// the volume as not free. The row itself still says `available` with no
/// sandbox: the test takes away the constraint that would refuse that, so
/// the mount row is all that says the volume is in use. One statement that
/// locks the row and reads the mount rows would read it as free.
#[tokio::test]
async fn lock_volume_owner_reads_a_mount_row_that_a_writer_committed_while_it_waited() -> TestResult
{
    let db = pg_test_db().await?;
    insert_the_bound_sandbox(&db.pool).await?;
    drop_the_constraints_of_a_bound_volume(&db.pool).await?;
    let org = OrgId::from_uuid(SEED_ORG_ID);
    insert(&db.pool, vol(1)).await?;

    // The writer has one of the pool's two connections and the lock the
    // other, so the polls run on the writer's.
    let mut writer = db.pool.begin().await?;
    insert_mount(&mut *writer, vol(1), "/data").await?;
    let db_of_the_lock = Db::from(db.pool.clone());
    let lock = tokio::spawn(async move {
        let mut tx = db_of_the_lock.begin().await?;
        let locked = lock_volume_owner(&mut tx, org, vol(1)).await?;
        tx.rollback().await?;
        Ok::<_, DbError>(locked)
    });
    let seen = seen_waiting(&mut *writer, &lock, "the lock").await;
    // The writer ends before any assert, so a failure leaves no blocked lock.
    writer.commit().await?;
    let locked = lock.await.expect("lock task")?;
    assert_eq!(seen, Ok(()));
    let mounted = LockedVolume {
        user_id: UserId::from_uuid(SEED_USER_ID),
        free: false,
    };
    assert_eq!(locked, Some(mounted));
    let row = sqlx::query_as::<_, (String, Option<Uuid>)>(sql!(
        "SELECT bind_state, bound_sandbox_id FROM volumes WHERE id = $1"
    ));
    let row = row.bind(vol(1)).fetch_one(&db.pool).await?;
    assert_eq!(row, ("available".to_owned(), None));
    Ok(())
}

/// The lock judges the expiry after it has the row, not as the volume was
/// when it asked. Volumes 1 and 2 are `attached` and each has a mount row.
/// Volume 1 is an hour past its lifetime: in use, it is not expired. A
/// writer removes both mount rows, makes both volumes `available` and
/// commits while the lock of volume 1 waits. Volume 1 is then free and past
/// its lifetime, so it is expired: the lock returns `None`, as
/// [`volume_by_id`] reads it, and the row stays for the next pass. Volume 2
/// differs only in its age: the lock returns it, as free. One statement that
/// locks the row and judges the expiry would read the mount row of volume 1
/// as it was before the wait, and return the volume as free.
#[tokio::test]
async fn lock_volume_owner_judges_the_expiry_of_a_volume_that_a_writer_freed_while_it_waited()
-> TestResult {
    let db = pg_test_db().await?;
    insert_the_bound_sandbox(&db.pool).await?;
    let org = OrgId::from_uuid(SEED_ORG_ID);
    for (volume, path) in [(vol(1), "/data"), (vol(2), "/other")] {
        insert(&db.pool, volume).await?;
        set_bind_state(&db.pool, volume, "attached").await?;
        insert_mount(&db.pool, volume, path).await?;
    }
    backdate(&db.pool, &[vol(1)], HOUR).await?;
    let in_use = lock_volume_owner_in_a_transaction_of_its_own(&db.pool, vol(1)).await?;
    assert_eq!(in_use.map(|row| row.free), Some(false));

    // The writer has one of the pool's two connections and the lock the
    // other, so the polls run on the writer's.
    let mut writer = db.pool.begin().await?;
    sqlx::query(sql!("DELETE FROM volume_mounts WHERE volume_id = ANY($1)"))
        .bind([vol(1), vol(2)])
        .execute(&mut *writer)
        .await?;
    for volume in [vol(1), vol(2)] {
        set_bind_state(&mut *writer, volume, "available").await?;
    }
    let db_of_the_lock = Db::from(db.pool.clone());
    let lock = tokio::spawn(async move {
        let mut tx = db_of_the_lock.begin().await?;
        let aged = lock_volume_owner(&mut tx, org, vol(1)).await?;
        let young = lock_volume_owner(&mut tx, org, vol(2)).await?;
        tx.rollback().await?;
        Ok::<_, DbError>((aged, young))
    });
    let seen = seen_waiting(&mut *writer, &lock, "the lock").await;
    // The writer ends before any assert, so a failure leaves no blocked lock.
    writer.commit().await?;
    let (aged, young) = lock.await.expect("lock task")?;
    assert_eq!(seen, Ok(()));
    assert_eq!(aged, None);
    let free = LockedVolume {
        user_id: UserId::from_uuid(SEED_USER_ID),
        free: true,
    };
    assert_eq!(young, Some(free));
    assert_eq!(volume_by_id(&db.pool, org, vol(1)).await?, None);
    assert_eq!(volume_ids(&db.pool).await?, [vol(1), vol(2)]);
    Ok(())
}

/// [`lock_volume_owner`] for a volume of the seed org, in a transaction that
/// is rolled back.
async fn lock_volume_owner_in_a_transaction_of_its_own(
    pool: &sqlx::PgPool,
    volume: Uuid,
) -> TestResult<Option<LockedVolume>> {
    let mut tx = Db::from(pool.clone()).begin().await?;
    let locked = lock_volume_owner(&mut tx, OrgId::from_uuid(SEED_ORG_ID), volume).await?;
    tx.rollback().await?;
    Ok(locked)
}

/// The lock holds the row of an expired volume, though it returns `None`
/// for it: it judges the expiry after it has the row. While the transaction
/// of the lock is open, a pass goes over the volume and deletes nothing.
/// When the transaction has ended, the next pass deletes the volume.
#[tokio::test]
async fn lock_volume_owner_holds_the_row_of_an_expired_volume_to_the_end_of_its_transaction()
-> TestResult {
    let db = pg_test_db().await?;
    insert(&db.pool, id(1)).await?;
    backdate(&db.pool, &[id(1)], HOUR).await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let locked = lock_volume_owner(&mut tx, OrgId::from_uuid(SEED_ORG_ID), id(1)).await?;
    assert_eq!(locked, None);
    assert_eq!(prune_expired_volumes(&db.pool, 10).await?, 0);
    assert_eq!(volume_ids(&db.pool).await?, [id(1)]);
    tx.rollback().await?;

    assert_eq!(prune_expired_volumes(&db.pool, 10).await?, 1);
    assert!(volume_ids(&db.pool).await?.is_empty());
    Ok(())
}

/// The words of `source` in lowercase, with one space between them. A line
/// that starts with `//` is left out.
fn code_words(source: &str) -> String {
    let words: Vec<&str> = source
        .lines()
        .filter(|line| !line.trim_start().starts_with("//"))
        .flat_map(str::split_whitespace)
        .collect();
    words.join(" ").to_ascii_lowercase()
}

/// Whether `rest`, the text after `update` and a space, starts with the
/// table `volumes`: `only` and a space or not, and then a word, up to the
/// next space, that has `volumes` as a whole name in it. A name is a run of
/// ASCII letters, digits and `_`. Every other character ends a name.
fn names_volumes(rest: &str) -> bool {
    let rest = rest.strip_prefix("only ").unwrap_or(rest);
    let table = rest.split(' ').next().unwrap_or_default();
    table
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .any(|name| name == "volumes")
}

/// How many times `code`, the output of [`code_words`], has an `UPDATE` of
/// the table `volumes`.
fn updates_of_volumes(code: &str) -> usize {
    code.split("update ")
        .skip(1)
        .filter(|rest| names_volumes(rest))
        .count()
}

/// No statement of `lib.rs`, the file of the verbs that insert, read, lock,
/// delete and expire a volume, changes a row after its insert. This test
/// guards that, for that one file: it fails when `lib.rs` gains an `UPDATE`
/// of `volumes`, or an upsert.
///
/// The test does not read `bind.rs`, the file of the verbs that reserve,
/// mount and free a volume. Those verbs do change a row after its insert.
/// They write the columns of the bind: the state and the sandbox, the
/// operation and the command counter, the failure reason, the node and the
/// time it was asked, and the file system with the time it was made and
/// the uid and the gid that own it. No statement there writes `org_id` or
/// `user_id`, the owner of the volume; this test does not check that.
///
/// So a row keeps the owner that a caller read with [`volume_by_id`],
/// which takes no lock. A delete does not rest on it. A caller that lets
/// only the owner delete reads the owner again under the row lock of
/// [`lock_volume_owner`], in the transaction of the delete.
///
/// The test reads one file as text: it is a guard, not a proof. What it
/// does, and what it does not see:
/// - It reads `lib.rs` of this crate, as the file is at the build. It does
///   not see a statement in another crate, in a migration or in a second
///   production file of this crate, as `bind.rs`. It does not see a verb
///   or a table name that is not in the text of the file, as one that a
///   variable holds.
/// - It reads the text of the file and not the value of a string. An escape
///   in a string, such as `\n`, is a `\` and a letter for the test, and it
///   is not white space. A name that the file writes in parts or with an
///   escape in it, as `vol\u{75}mes`, is not seen.
/// - [`code_words`] leaves out a line that starts with `//`. A comment
///   after code on the same line stays, and so does a `/* */` comment: an
///   `UPDATE` of the table that is only named there fails the test.
/// - The count of `delete from volumes` must be 2, the two deletes of
///   `lib.rs`. The count shows that the scan sees the statements. A third
///   one in `lib.rs` fails the test until the count changes. A delete in
///   another spelling, as with a schema, is not counted. A delete from a
///   table whose name starts with `volumes` is counted.
/// - [`updates_of_volumes`] finds `update` and white space, then `only` and
///   white space or not, and takes the next word, up to the next white
///   space. It counts the word when `volumes` is a whole name in it. A name
///   is a run of ASCII letters, digits and `_`. Every other character ends
///   a name, also `$` and a letter that is not ASCII. So the name is alone
///   or after a schema and a `.`, in quotes or in parentheses or not, in
///   upper or lower case, on one line or on more. The text after the name
///   can start with no white space: with `;`, with `,`, with a comment or
///   with an escape, as in `volumes;`, `volumes/*` and `volumes\n`.
/// - It also counts a word with the name in it when the table of the
///   update is another one, as in `volumes.old`, `old,volumes` and
///   `volumes$old`. It does not count a longer name, as `volumes_copy` and
///   `my_volumes`.
/// - It does not find the table when `update` has no white space after it,
///   as in `UPDATE"volumes"` and `UPDATE\nvolumes`. It does not find it
///   when the name is not in the next word, as after a comment with white
///   space in it or after it, after `(` and a space, with a space beside
///   the `.`, after a `\` at the end of a line of a string, or in a second
///   string, as in `"UPDATE ", "volumes"`. It does not find it when an
///   escape that ends in a letter or a digit, as `\n`, `\t` or `\r`, is
///   right before the name, as in `ONLY\nvolumes`: the name there is
///   `nvolumes`. It does not find a `MERGE`.
/// - The count of `do update` must be 0: an upsert, of any table. It does
///   not see an upsert where the text between `do` and `update` is more
///   than white space: an escape, a comment, or a `\` at the end of a line
///   of a string.
#[test]
fn the_store_changes_no_volume_after_its_insert() {
    let code = code_words(include_str!("lib.rs"));
    assert_eq!(code.matches("delete from volumes").count(), 2);
    assert_eq!(updates_of_volumes(&code), 0);
    assert_eq!(code.matches("do update").count(), 0);

    // The scan itself: it finds one update of the table in each of the
    // first six statements, and none in the other four.
    for (statement, updates) in [
        ("UPDATE volumes SET user_id = $1", 1),
        ("UPDATE public.volumes SET user_id = $1", 1),
        ("UPDATE ONLY volumes SET user_id = $1", 1),
        ("update only\n  public.volumes v\n set org_id = $1", 1),
        ("UPDATE \"public\".\"volumes\" SET user_id = $1", 1),
        ("UPDATE ONLY (volumes) SET user_id = $1", 1),
        ("UPDATE users SET display_name = $1", 0),
        ("UPDATE volumes_copy SET user_id = $1", 0),
        ("SELECT id FROM volumes WHERE id = $1 FOR UPDATE", 0),
        ("DELETE FROM volumes WHERE id = $1", 0),
    ] {
        let found = updates_of_volumes(&code_words(statement));
        assert_eq!(found, updates, "{statement}");
    }

    // The same scan on text as a source file has it. In the raw strings an
    // escape is a `\` and a letter, as `include_str!` gives it, and it is
    // not white space. The name ends at the `\`, and at every other
    // character that is not of a name: nine statements with an update of
    // the table, and two without one.
    for (source, updates) in [
        (r"UPDATE volumes\nSET user_id = $1 WHERE id = $2", 1),
        (r"UPDATE volumes\tSET user_id = $1", 1),
        (r"UPDATE volumes\r\nSET user_id = $1", 1),
        (r"UPDATE ONLY public.volumes\nSET user_id = $1", 1),
        (r#"UPDATE \"public\".\"volumes\"\nSET user_id = $1"#, 1),
        (r"UPDATE volumes--owner\nSET user_id = $1", 1),
        ("UPDATE volumes/*owner*/SET user_id = $1", 1),
        ("UPDATE volumes;SELECT 1", 1),
        ("UPDATE volumes,users SET user_id = $1", 1),
        (r"UPDATE volumes_copy\nSET user_id = $1", 0),
        (r"UPDATE users\nSET display_name = $1", 0),
    ] {
        let found = updates_of_volumes(&code_words(source));
        assert_eq!(found, updates, "{source}");
    }
}
