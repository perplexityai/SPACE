use std::time::{Duration, Instant};

use pplx_space_accounts::{OrgId, UserId};
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, pg_test_db};
use pplx_space_postgres_pool::{DbError, DbErrorKind, Executor};
use pplx_space_public_api::limits::MAX_VOLUME_MIB;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use time::OffsetDateTime;
use uuid::Uuid;

use crate::{
    InsertVolumeError, NewVolume, VolumeRows, count_expired_volumes, insert_volume,
    org_volume_rows, prune_expired_volumes, user_volume_rows,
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

    let mut tx = db.pool.begin().await?;
    for (volume, org, user, past_expiry_secs, ..) in cases {
        insert_for(&mut *tx, volume, org, user).await?;
        backdate(&mut *tx, &[volume], past_expiry_secs).await?;
    }
    let mut expired_by_the_reads = Vec::new();
    for (volume, org, user, _, before, _) in cases {
        let by_user = user_volume_rows(&mut *tx, UserId::from_uuid(user)).await?;
        let by_org = org_volume_rows(&mut *tx, OrgId::from_uuid(org)).await?;
        assert_eq!((by_user, by_org), (before, before), "volume {volume}");
        if by_user == VolumeRows::ExpiredOnly {
            expired_by_the_reads.push(volume);
        }
    }
    assert_eq!(count_expired_volumes(&mut *tx).await?, 2);

    assert_eq!(prune_expired_volumes(&mut *tx, 10).await?, 2);
    let left = volume_ids(&mut *tx).await?;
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
        let by_user = user_volume_rows(&mut *tx, UserId::from_uuid(user)).await?;
        let by_org = org_volume_rows(&mut *tx, OrgId::from_uuid(org)).await?;
        assert_eq!((by_user, by_org), (after, after), "volume {volume}");
    }
    assert_eq!(count_expired_volumes(&mut *tx).await?, 0);
    assert_eq!(prune_expired_volumes(&mut *tx, 10).await?, 0);
    assert_eq!(volume_ids(&mut *tx).await?, [id(1)]);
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

/// The `DELETE` judges the row it deletes, not only the row it selected. A
/// pass selects an expired volume and waits for a transaction that has
/// changed the volume's `created_at`; when that commits a live volume, the
/// pass leaves it. No verb changes `created_at` today, so the test does it
/// in SQL.
#[tokio::test]
async fn prune_expired_volumes_keeps_a_volume_that_stopped_being_expired_while_it_waited()
-> TestResult {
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
    // A lock request that the holder blocks. Each poll takes 10 ms.
    let blocked = sql!(
        "SELECT EXISTS (
             SELECT 1 FROM pg_locks
              WHERE NOT granted AND pg_backend_pid() = ANY(pg_blocking_pids(pid))
         )
           FROM pg_sleep(0.01)"
    );
    let deadline = Instant::now() + Duration::from_secs(30);
    let seen = loop {
        if pass.is_finished() {
            break Err("the pass finished without waiting for the row".to_owned());
        }
        let waiting = sqlx::query_scalar::<_, bool>(blocked);
        match waiting.fetch_one(&mut *holder).await {
            Ok(true) => break Ok(()),
            Ok(false) if Instant::now() < deadline => {}
            Ok(false) => break Err("the pass was not seen waiting for the row".to_owned()),
            Err(error) => break Err(error.to_string()),
        }
    };
    // The holder ends before any assert, so a failure leaves no blocked pass.
    holder.commit().await?;
    let deleted = pass.await.expect("pass task")?;
    assert_eq!(seen, Ok(()));
    assert_eq!(deleted, 0);
    assert_eq!(volume_ids(&db.pool).await?, [id(1)]);
    assert_eq!(count_expired_volumes(&db.pool).await?, 0);
    Ok(())
}
