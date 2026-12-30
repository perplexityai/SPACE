//! A volume in use (reserved for a sandbox, mounted in one, or left bound by
//! a failed attach) does not expire and is not deleted. Only the state of the
//! row holds that back: once the volume is available again its age counts as
//! if it had never been in use.
//!
//! No verb of the store writes a state or a mount row yet, so the tests write
//! them with their own statements. A volume is bound only to a sandbox that
//! has its row ([`insert_sandbox`], [`new_sandbox`]); the other test files of
//! the store use the two helpers too.

use std::time::{Duration, Instant};

use pplx_space_accounts::{OrgId, UserId};
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, pg_test_db};
use pplx_space_postgres_pool::{Db, Executor};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

use crate::{
    NewVolume, VolumeRows, count_expired_volumes, delete_volume, insert_volume, lock_volume_owner,
    org_volume_rows, prune_expired_volumes, user_volume_rows, volume_by_id,
};

/// The three states of a volume in use, each with the failure reason that
/// the schema asks of it, and a state word that only a later release knows:
/// to this release every word but `available` is a volume in use.
const IN_USE: [(&str, Option<&str>); 4] = [
    ("attaching", None),
    ("attached", None),
    ("failed_bound", Some("mount_failed")),
    ("detaching", None),
];

const HOUR: i64 = 60 * 60;

fn id(n: u128) -> Uuid {
    Uuid::from_u128(n)
}

async fn insert_org_with_user(pool: &PgPool, org_id: Uuid, user_id: Uuid) -> TestResult {
    sqlx::query(sql!(
        "INSERT INTO organizations (id, name, slug) VALUES ($1, 'in use test', $2)"
    ))
    .bind(org_id)
    .bind(format!("in-use-test-{org_id}"))
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO users (id, email, password_hash, display_name, org_id, role)
         VALUES ($1, $2, 'unused', 'in use test', $3, 'member')"
    ))
    .bind(user_id)
    .bind(format!("in-use-test-{user_id}@example.com"))
    .bind(org_id)
    .execute(pool)
    .await?;
    Ok(())
}

/// Insert volume `id` of `user_id` in `org_id` with the store's own verb: it
/// is available and its `created_at` is the database's `now()`.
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
        tenant_id: None,
        created_by: None,
        limit_mib: 1,
    };
    insert_volume(executor, &new).await?;
    Ok(())
}

async fn insert(executor: impl Executor<'_>, id: Uuid) -> TestResult {
    insert_for(executor, id, SEED_ORG_ID, SEED_USER_ID).await
}

/// Make `ids` `past_expiry_secs` seconds older than 720 hours, by the
/// database clock.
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

/// Insert the row of sandbox `id`, started, of `user_id` in `org_id`.
pub(super) async fn insert_sandbox(
    executor: impl Executor<'_>,
    id: Uuid,
    org_id: Uuid,
    user_id: Uuid,
) -> TestResult {
    sqlx::query(sql!(
        "INSERT INTO sandboxes (id, user_id, org_id, lifecycle, network_policy_generation)
         VALUES ($1, $2, $3, 'started', 1)"
    ))
    .bind(id)
    .bind(user_id)
    .bind(org_id)
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}

/// A new sandbox of the seed user in the seed organization, with its row.
pub(super) async fn new_sandbox(executor: impl Executor<'_>) -> TestResult<Uuid> {
    let id = Uuid::now_v7();
    insert_sandbox(executor, id, SEED_ORG_ID, SEED_USER_ID).await?;
    Ok(id)
}

/// Put volume `id` in the state `word`, bound to `sandbox_id`. This changes
/// the state columns and nothing else.
async fn bind(
    executor: impl Executor<'_>,
    id: Uuid,
    (word, failure_reason): (&str, Option<&str>),
    sandbox_id: Uuid,
) -> TestResult {
    sqlx::query(sql!(
        "UPDATE volumes SET bind_state = $2, bound_sandbox_id = $3, failure_reason = $4
          WHERE id = $1"
    ))
    .bind(id)
    .bind(word)
    .bind(sandbox_id)
    .bind(failure_reason)
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}

/// Make volume `id` available again, as a release does. This changes the
/// state columns and nothing else.
async fn unbind(executor: impl Executor<'_>, id: Uuid) -> TestResult {
    sqlx::query(sql!(
        "UPDATE volumes SET bind_state = 'available', bound_sandbox_id = NULL,
                failure_reason = NULL
          WHERE id = $1"
    ))
    .bind(id)
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}

async fn mount_at_data(executor: impl Executor<'_>, id: Uuid, sandbox_id: Uuid) -> TestResult {
    sqlx::query(sql!(
        "INSERT INTO volume_mounts (volume_id, org_id, sandbox_id, path, access, operation_id)
         SELECT v.id, v.org_id, $2, '/data', 'write', $3 FROM volumes v WHERE v.id = $1"
    ))
    .bind(id)
    .bind(sandbox_id)
    .bind(Uuid::now_v7())
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}

/// The id and the state of every row, lowest id first.
async fn states(executor: impl Executor<'_>) -> TestResult<Vec<(Uuid, String)>> {
    Ok(
        sqlx::query_as(sql!("SELECT id, bind_state FROM volumes ORDER BY id"))
            .fetch_all(executor.into_sqlx())
            .await?,
    )
}

async fn mount_count(executor: impl Executor<'_>) -> TestResult<i64> {
    Ok(
        sqlx::query_scalar(sql!("SELECT COUNT(*) FROM volume_mounts"))
            .fetch_one(executor.into_sqlx())
            .await?,
    )
}

/// What [`wait_until_blocked`] answers when the other session ended without
/// waiting.
const FINISHED: &str = "the statement finished without waiting for the row";

/// Wait until a statement of another session waits for a lock that `holder`
/// holds. `finished` says that the other session ended without waiting.
pub(super) async fn wait_until_blocked<C>(
    holder: &mut C,
    finished: impl Fn() -> bool,
) -> Result<(), String>
where
    for<'a> &'a mut C: Executor<'a>,
{
    // A lock request that the holder blocks. Each poll takes 10 ms.
    let blocked = sql!(
        "SELECT EXISTS (
             SELECT 1 FROM pg_locks
              WHERE NOT granted AND pg_backend_pid() = ANY(pg_blocking_pids(pid))
         )
           FROM pg_sleep(0.01)"
    );
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if finished() {
            return Err(FINISHED.to_owned());
        }
        match sqlx::query_scalar::<_, bool>(blocked)
            .fetch_one((&mut *holder).into_sqlx())
            .await
        {
            Ok(true) => return Ok(()),
            Ok(false) if Instant::now() < deadline => {}
            Ok(false) => return Err("the statement was not seen waiting for the row".to_owned()),
            Err(error) => return Err(error.to_string()),
        }
    }
}

/// Four volumes are an hour past 720 hours and differ only in their state.
/// The available one is expired for every verb and a pass deletes it. The
/// three in use are not expired for any verb, and the pass leaves them.
///
/// One transaction seeds the rows and calls the verbs, so they all judge by
/// one `now()`. Each volume has an org and a user of its own, so each owner
/// read is of one row.
#[tokio::test]
async fn a_volume_in_use_does_not_expire() -> TestResult {
    let db = pg_test_db().await?;
    // (volume, its org, its user, the state it is put in or None for
    // available).
    let cases = [
        (id(1), id(101), id(201), None),
        (id(2), id(102), id(202), Some(IN_USE[0])),
        (id(3), id(103), id(203), Some(IN_USE[1])),
        (id(4), id(104), id(204), Some(IN_USE[2])),
        (id(5), id(105), id(205), Some(IN_USE[3])),
    ];
    for (_, org, user, _) in cases {
        insert_org_with_user(&db.pool, org, user).await?;
    }

    let mut tx = db.pool.begin().await?;
    for (volume, org, user, state) in cases {
        insert_for(&mut *tx, volume, org, user).await?;
        backdate(&mut *tx, &[volume], HOUR).await?;
        if let Some(state) = state {
            let sandbox = Uuid::now_v7();
            insert_sandbox(&mut *tx, sandbox, org, user).await?;
            bind(&mut *tx, volume, state, sandbox).await?;
        }
    }
    for (volume, org, user, state) in cases {
        let in_use = state.is_some();
        let rows = if in_use {
            VolumeRows::Live
        } else {
            VolumeRows::ExpiredOnly
        };
        let by_user = user_volume_rows(&mut *tx, UserId::from_uuid(user)).await?;
        let by_org = org_volume_rows(&mut *tx, OrgId::from_uuid(org)).await?;
        assert_eq!((by_user, by_org), (rows, rows), "volume {volume}");
        let by_id = volume_by_id(&mut *tx, OrgId::from_uuid(org), volume).await?;
        assert_eq!(by_id.is_some(), in_use, "volume {volume}");
    }
    assert_eq!(count_expired_volumes(&mut *tx).await?, 1);

    assert_eq!(prune_expired_volumes(&mut *tx, 10).await?, 1);
    assert_eq!(
        states(&mut *tx).await?,
        [
            (id(2), "attaching".to_owned()),
            (id(3), "attached".to_owned()),
            (id(4), "failed_bound".to_owned()),
            (id(5), "detaching".to_owned()),
        ]
    );
    assert_eq!(count_expired_volumes(&mut *tx).await?, 0);
    assert_eq!(prune_expired_volumes(&mut *tx, 10).await?, 0);
    tx.rollback().await?;
    Ok(())
}

/// A delete of a volume in use reports that it removed nothing, and the
/// volume, its state and its mount row are as they were. The same volume is
/// deleted once it is available. Each state is tried on a volume of its own,
/// next to an available volume that the same delete removes.
#[tokio::test]
async fn delete_volume_leaves_a_volume_in_use() -> TestResult {
    let db = pg_test_db().await?;
    let org = OrgId::from_uuid(SEED_ORG_ID);
    insert(&db.pool, id(1)).await?;
    assert!(delete_volume(&db.pool, org, id(1)).await?);

    for (n, state) in (2..).zip(IN_USE) {
        let volume = id(n);
        let sandbox = new_sandbox(&db.pool).await?;
        insert(&db.pool, volume).await?;
        bind(&db.pool, volume, state, sandbox).await?;
        mount_at_data(&db.pool, volume, sandbox).await?;
        let before = states(&db.pool).await?;
        assert_eq!(before, [(volume, state.0.to_owned())]);

        assert!(!delete_volume(&db.pool, org, volume).await?, "{state:?}");
        assert_eq!(states(&db.pool).await?, before, "{state:?}");
        assert_eq!(mount_count(&db.pool).await?, 1, "{state:?}");
        // The volume is not expired, so the read still returns it.
        assert!(volume_by_id(&db.pool, org, volume).await?.is_some());

        sqlx::query(sql!("DELETE FROM volume_mounts WHERE volume_id = $1"))
            .bind(volume)
            .execute(&db.pool)
            .await?;
        unbind(&db.pool, volume).await?;
        assert!(delete_volume(&db.pool, org, volume).await?, "{state:?}");
        assert!(states(&db.pool).await?.is_empty());
    }
    Ok(())
}

/// The time in use does not move the expiry time. A volume that is older
/// than 720 hours is not expired while it is in use, and it is expired from
/// the instant it is available again: no verb reads it, a delete reports
/// nothing removed, and a pass deletes it.
#[tokio::test]
async fn a_volume_that_is_available_again_expires_by_its_first_age() -> TestResult {
    let db = pg_test_db().await?;
    let org = OrgId::from_uuid(SEED_ORG_ID);
    for (n, state) in (1..).zip(IN_USE) {
        let volume = id(n);
        let mut tx = db.pool.begin().await?;
        insert(&mut *tx, volume).await?;
        backdate(&mut *tx, &[volume], HOUR).await?;
        let sandbox = new_sandbox(&mut *tx).await?;
        bind(&mut *tx, volume, state, sandbox).await?;
        assert!(volume_by_id(&mut *tx, org, volume).await?.is_some());
        assert_eq!(count_expired_volumes(&mut *tx).await?, 0, "{state:?}");

        unbind(&mut *tx, volume).await?;
        assert_eq!(volume_by_id(&mut *tx, org, volume).await?, None);
        assert_eq!(count_expired_volumes(&mut *tx).await?, 1, "{state:?}");
        assert!(!delete_volume(&mut *tx, org, volume).await?, "{state:?}");
        assert_eq!(prune_expired_volumes(&mut *tx, 10).await?, 1, "{state:?}");
        assert!(states(&mut *tx).await?.is_empty());
        tx.rollback().await?;
    }
    Ok(())
}

/// A pass does not delete a volume that is being reserved, and it does not
/// wait for it. Volume 1 is expired, and a transaction that reserves it is
/// open: the pass ends without waiting and deletes nothing. When the
/// transaction commits, the volume is in use, and the next pass leaves it.
#[tokio::test]
async fn prune_expired_volumes_passes_over_a_volume_that_is_being_reserved() -> TestResult {
    let db = pg_test_db().await?;
    insert(&db.pool, id(1)).await?;
    backdate(&db.pool, &[id(1)], HOUR).await?;
    assert_eq!(count_expired_volumes(&db.pool).await?, 1);

    // The holder has one of the pool's two connections and the pass the
    // other, so the polls run on the holder's.
    let sandbox = new_sandbox(&db.pool).await?;
    let mut holder = db.pool.begin().await?;
    bind(&mut *holder, id(1), IN_USE[0], sandbox).await?;
    let pool = db.pool.clone();
    let pass = tokio::spawn(async move { prune_expired_volumes(&pool, 10).await });
    let waited = wait_until_blocked(&mut *holder, || pass.is_finished()).await;
    // The holder ends before any assert, so a failure leaves no blocked pass.
    holder.commit().await?;
    let deleted = pass.await.expect("pass task")?;
    assert_eq!(waited, Err(FINISHED.to_owned()));
    assert_eq!(deleted, 0);
    assert_eq!(states(&db.pool).await?, [(id(1), "attaching".to_owned())]);

    assert_eq!(prune_expired_volumes(&db.pool, 10).await?, 0);
    assert_eq!(states(&db.pool).await?, [(id(1), "attaching".to_owned())]);
    Ok(())
}

/// Lock the row of volume `id` to the end of the transaction, as a
/// transaction that works on that volume does. Whether the row is there.
async fn lock_row(executor: impl Executor<'_>, id: Uuid) -> TestResult<bool> {
    let row =
        sqlx::query_scalar::<_, Uuid>(sql!("SELECT id FROM volumes WHERE id = $1 FOR UPDATE"))
            .bind(id)
            .fetch_optional(executor.into_sqlx())
            .await?;
    Ok(row.is_some())
}

/// A pass never waits for the row of one volume while it holds the row of
/// another, so it is no half of a deadlock with a transaction that locks
/// two volumes. Volumes 1, 2 and 3 are expired, and another transaction
/// holds volume 2. The pass takes volumes 1 and 3 and ends without waiting
/// for volume 2. The other transaction then asks for volume 1, finds it
/// gone, and commits. Volume 2 is left for the next pass, which deletes it.
///
/// A pass that waited for volume 2 while it held volume 1 would be in a
/// deadlock with the other transaction's request for volume 1.
#[tokio::test]
async fn prune_expired_volumes_does_not_wait_for_a_volume_while_it_holds_another() -> TestResult {
    let db = pg_test_db().await?;
    for n in 1..=3 {
        insert(&db.pool, id(n)).await?;
    }
    backdate(&db.pool, &[id(1), id(2), id(3)], HOUR).await?;

    let mut other = db.pool.begin().await?;
    assert!(lock_row(&mut *other, id(2)).await?);
    let pool = db.pool.clone();
    let pass = tokio::spawn(async move { prune_expired_volumes(&pool, 10).await });
    let waited = wait_until_blocked(&mut *other, || pass.is_finished()).await;
    // The other transaction asks for its second volume. Against a pass that
    // waits for volume 2 while it holds volume 1 this is a deadlock, which
    // PostgreSQL ends by failing one of the two; an assert below then fails.
    let first_is_there = lock_row(&mut *other, id(1)).await;
    other.commit().await?;
    let deleted = pass.await.expect("pass task");
    assert_eq!(waited, Err(FINISHED.to_owned()));
    assert_eq!(deleted?, 2);
    assert!(!first_is_there?);
    assert_eq!(states(&db.pool).await?, [(id(2), "available".to_owned())]);

    assert_eq!(prune_expired_volumes(&db.pool, 10).await?, 1);
    assert!(states(&db.pool).await?.is_empty());
    Ok(())
}

/// A delete does not remove a volume that was reserved while the delete
/// waited for the row. The delete waits for a transaction that has changed
/// the volume's state; when that commits a volume in use, the delete reports
/// nothing removed and the volume stays.
#[tokio::test]
async fn delete_volume_keeps_a_volume_that_was_reserved_while_it_waited() -> TestResult {
    let db = pg_test_db().await?;
    let org = OrgId::from_uuid(SEED_ORG_ID);
    insert(&db.pool, id(1)).await?;

    let sandbox = new_sandbox(&db.pool).await?;
    let mut holder = db.pool.begin().await?;
    bind(&mut *holder, id(1), IN_USE[0], sandbox).await?;
    let pool = db.pool.clone();
    let delete = tokio::spawn(async move { delete_volume(&pool, org, id(1)).await });
    let seen = wait_until_blocked(&mut *holder, || delete.is_finished()).await;
    holder.commit().await?;
    let deleted = delete.await.expect("delete task")?;
    assert_eq!(seen, Ok(()));
    assert!(!deleted);
    assert_eq!(states(&db.pool).await?, [(id(1), "attaching".to_owned())]);
    Ok(())
}

/// One place says what a volume in use is: the file of the verbs that read,
/// lock, delete and expire a volume names the state column once, in the text
/// that the expiry rule, the delete and the lock are all built from. A
/// statement there that judged the state by a rule of its own would name the
/// column a second time. The names of the modules are not statements. The
/// verbs that write the state are in a file of their own.
#[test]
fn the_store_says_in_one_place_which_volume_is_in_use() {
    let reads: usize = include_str!("lib.rs")
        .lines()
        .map(str::trim_start)
        .filter(|line| !line.starts_with("//") && !line.starts_with("mod "))
        .map(|line| line.matches("bind_state").count())
        .sum();
    assert_eq!(reads, 1);
}

/// What the lock reads of volume `id`, and what a delete in the lock's
/// transaction then does: whether the lock says the volume is free (`None`
/// when it finds no row), and whether the delete removed the row. The
/// transaction is rolled back, so the row is as before.
async fn free_and_deleted(pool: &PgPool, id: Uuid) -> TestResult<(Option<bool>, bool)> {
    let org = OrgId::from_uuid(SEED_ORG_ID);
    let mut tx = Db::from(pool.clone()).begin().await?;
    let locked = lock_volume_owner(&mut tx, org, id).await?;
    let deleted = delete_volume(&mut tx, org, id).await?;
    tx.rollback().await?;
    Ok((locked.map(|row| row.free), deleted))
}

/// The lock and the delete agree on which volume is free, for every state
/// word, when the word is all that tells: the check that ties the word to a
/// sandbox is dropped, so the row names no sandbox and has no mount row.
/// An available volume is free and a delete under the lock removes it. With
/// each of the other words, the three of today and one of a later release,
/// the lock says that the volume is not free and the delete leaves it. From
/// the second step on the volume is an hour past its age: available, it is
/// expired and the lock finds no row; in use, it is not expired, and the
/// lock finds it.
#[tokio::test]
async fn the_lock_and_the_delete_agree_on_which_volume_is_free() -> TestResult {
    let db = pg_test_db().await?;
    insert(&db.pool, id(1)).await?;
    assert_eq!(free_and_deleted(&db.pool, id(1)).await?, (Some(true), true));

    backdate(&db.pool, &[id(1)], HOUR).await?;
    assert_eq!(free_and_deleted(&db.pool, id(1)).await?, (None, false));
    sqlx::query(sql!(
        "ALTER TABLE volumes DROP CONSTRAINT volumes_bound_sandbox_id_check"
    ))
    .execute(&db.pool)
    .await?;
    for (word, failure_reason) in IN_USE {
        sqlx::query(sql!(
            "UPDATE volumes SET bind_state = $2, failure_reason = $3 WHERE id = $1"
        ))
        .bind(id(1))
        .bind(word)
        .bind(failure_reason)
        .execute(&db.pool)
        .await?;
        let answers = free_and_deleted(&db.pool, id(1)).await?;
        assert_eq!(answers, (Some(false), false), "{word}");
    }
    let last = (id(1), "detaching".to_owned(), None, 0);
    assert_eq!(held_rows(&db.pool).await?, [last]);
    Ok(())
}

/// The one thing that makes a volume a volume in use, with the other two
/// saying that it is not. The schema lets no such row be written: a check
/// ties the sandbox to the word, and a key ties a mount row to the sandbox of
/// its volume. A test takes one of the two away to write its row, and changes
/// nothing else.
#[derive(Clone, Copy, Debug)]
enum HeldBy {
    /// The word is the one of [`IN_USE`] that only a later release knows, and
    /// the row names no sandbox. The check is dropped first.
    Word,
    /// The word is `available`, and the row names a sandbox. The check is
    /// dropped first.
    Sandbox,
    /// The word is `available`, the row names no sandbox, and a mount row
    /// names the volume. The key is dropped first.
    MountRow,
}

/// A row of `volumes` as the tests of [`HeldBy`] compare it: the id, the
/// state word, the sandbox that the row names, and the number of its mount
/// rows.
type HeldRow = (Uuid, String, Option<Uuid>, i64);

async fn held_rows(pool: &PgPool) -> TestResult<Vec<HeldRow>> {
    Ok(sqlx::query_as(sql!(
        "SELECT v.id, v.bind_state, v.bound_sandbox_id,
                (SELECT COUNT(*) FROM volume_mounts m WHERE m.volume_id = v.id)
           FROM volumes v
          ORDER BY v.id"
    ))
    .fetch_all(pool)
    .await?)
}

/// Hold volume `id` by `held_by` alone. A sandbox that a row names is a
/// started sandbox of the seed user that has its row. Returns the row as it
/// is then.
async fn hold(pool: &PgPool, id: Uuid, held_by: HeldBy) -> TestResult<HeldRow> {
    let sandbox = Uuid::now_v7();
    sqlx::query(sql!(
        "INSERT INTO sandboxes (id, user_id, org_id, lifecycle, network_policy_generation)
         VALUES ($1, $2, $3, 'started', 1)"
    ))
    .bind(sandbox)
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .execute(pool)
    .await?;
    let drop_the_check = sql!("ALTER TABLE volumes DROP CONSTRAINT volumes_bound_sandbox_id_check");
    match held_by {
        HeldBy::Word => {
            sqlx::query(drop_the_check).execute(pool).await?;
            let (word, _) = IN_USE[3];
            sqlx::query(sql!("UPDATE volumes SET bind_state = $2 WHERE id = $1"))
                .bind(id)
                .bind(word)
                .execute(pool)
                .await?;
            Ok((id, word.to_owned(), None, 0))
        }
        HeldBy::Sandbox => {
            sqlx::query(drop_the_check).execute(pool).await?;
            sqlx::query(sql!(
                "UPDATE volumes SET bound_sandbox_id = $2 WHERE id = $1"
            ))
            .bind(id)
            .bind(sandbox)
            .execute(pool)
            .await?;
            Ok((id, "available".to_owned(), Some(sandbox), 0))
        }
        HeldBy::MountRow => {
            sqlx::query(sql!(
                "ALTER TABLE volume_mounts
                  DROP CONSTRAINT volume_mounts_volume_id_sandbox_id_fkey"
            ))
            .execute(pool)
            .await?;
            mount_at_data(pool, id, sandbox).await?;
            Ok((id, "available".to_owned(), None, 1))
        }
    }
}

/// Take away what [`hold`] added to volume `id`, and nothing else.
async fn let_go(pool: &PgPool, id: Uuid, held_by: HeldBy) -> TestResult {
    let statement = match held_by {
        HeldBy::Word => sql!("UPDATE volumes SET bind_state = 'available' WHERE id = $1"),
        HeldBy::Sandbox => sql!("UPDATE volumes SET bound_sandbox_id = NULL WHERE id = $1"),
        HeldBy::MountRow => sql!("DELETE FROM volume_mounts WHERE volume_id = $1"),
    };
    sqlx::query(statement).bind(id).execute(pool).await?;
    Ok(())
}

/// Volumes 1 and 2 are both an hour past their age, and volume 2 is held.
/// Volume 1 differs only in that, and it is expired. The reads and the count
/// take volume 2 as live, a pass deletes volume 1 and keeps volume 2, and a
/// second pass changes nothing. Once volume 2 is let go it is expired by the
/// same age, and a pass deletes it.
async fn a_held_volume_does_not_expire(held_by: HeldBy) -> TestResult {
    let db = pg_test_db().await?;
    let org = OrgId::from_uuid(SEED_ORG_ID);
    let user = UserId::from_uuid(SEED_USER_ID);
    insert(&db.pool, id(1)).await?;
    insert(&db.pool, id(2)).await?;
    backdate(&db.pool, &[id(1), id(2)], HOUR).await?;
    let held = hold(&db.pool, id(2), held_by).await?;

    assert_eq!(count_expired_volumes(&db.pool).await?, 1, "{held_by:?}");
    assert!(volume_by_id(&db.pool, org, id(1)).await?.is_none());
    assert!(volume_by_id(&db.pool, org, id(2)).await?.is_some());
    assert_eq!(prune_expired_volumes(&db.pool, 10).await?, 1);
    assert_eq!(
        held_rows(&db.pool).await?,
        std::slice::from_ref(&held),
        "{held_by:?}"
    );
    assert_eq!(prune_expired_volumes(&db.pool, 10).await?, 0);
    assert_eq!(held_rows(&db.pool).await?, [held], "{held_by:?}");
    assert_eq!(user_volume_rows(&db.pool, user).await?, VolumeRows::Live);

    let_go(&db.pool, id(2), held_by).await?;
    assert_eq!(
        user_volume_rows(&db.pool, user).await?,
        VolumeRows::ExpiredOnly
    );
    assert_eq!(prune_expired_volumes(&db.pool, 10).await?, 1);
    assert!(held_rows(&db.pool).await?.is_empty(), "{held_by:?}");
    Ok(())
}

/// Volumes 1 and 2 are both young, and volume 2 is held. A delete of volume
/// 2 reports that it removed nothing, twice, and the row and what holds it
/// are as they were. The lock gives the same answer as the delete: volume 2
/// is not free, volume 1 is. The same delete removes volume 1, and removes
/// volume 2 once it is let go.
async fn a_delete_leaves_a_held_volume(held_by: HeldBy) -> TestResult {
    let db = pg_test_db().await?;
    let org = OrgId::from_uuid(SEED_ORG_ID);
    insert(&db.pool, id(1)).await?;
    insert(&db.pool, id(2)).await?;
    let held = hold(&db.pool, id(2), held_by).await?;
    let before = [(id(1), "available".to_owned(), None, 0), held.clone()];
    assert_eq!(held_rows(&db.pool).await?, before, "{held_by:?}");

    for _ in 0..2 {
        assert!(!delete_volume(&db.pool, org, id(2)).await?, "{held_by:?}");
        assert_eq!(held_rows(&db.pool).await?, before, "{held_by:?}");
    }
    let held_answers = free_and_deleted(&db.pool, id(2)).await?;
    assert_eq!(held_answers, (Some(false), false), "{held_by:?}");
    let free_answers = free_and_deleted(&db.pool, id(1)).await?;
    assert_eq!(free_answers, (Some(true), true), "{held_by:?}");
    assert_eq!(held_rows(&db.pool).await?, before, "{held_by:?}");
    assert!(delete_volume(&db.pool, org, id(1)).await?);
    assert_eq!(held_rows(&db.pool).await?, [held], "{held_by:?}");

    let_go(&db.pool, id(2), held_by).await?;
    assert!(delete_volume(&db.pool, org, id(2)).await?);
    assert!(held_rows(&db.pool).await?.is_empty(), "{held_by:?}");
    Ok(())
}

#[tokio::test]
async fn a_volume_that_only_its_word_holds_does_not_expire() -> TestResult {
    a_held_volume_does_not_expire(HeldBy::Word).await
}

#[tokio::test]
async fn an_available_volume_that_names_a_sandbox_does_not_expire() -> TestResult {
    a_held_volume_does_not_expire(HeldBy::Sandbox).await
}

#[tokio::test]
async fn an_available_volume_with_a_mount_row_does_not_expire() -> TestResult {
    a_held_volume_does_not_expire(HeldBy::MountRow).await
}

#[tokio::test]
async fn delete_volume_leaves_a_volume_that_only_its_word_holds() -> TestResult {
    a_delete_leaves_a_held_volume(HeldBy::Word).await
}

#[tokio::test]
async fn delete_volume_leaves_an_available_volume_that_names_a_sandbox() -> TestResult {
    a_delete_leaves_a_held_volume(HeldBy::Sandbox).await
}

#[tokio::test]
async fn delete_volume_leaves_an_available_volume_with_a_mount_row() -> TestResult {
    a_delete_leaves_a_held_volume(HeldBy::MountRow).await
}
