//! The schema that the `volume_filesystem_owner` migration adds, tested with
//! the migration's own two files: the uid and the gid of the owner of the
//! file system of a volume, their one `CHECK`, and the guarded down.
//!
//! Each test gets a database of its own that is migrated to the newest
//! version, so the migration is already applied there. A test that needs the
//! schema of before runs the down file, and one that needs the migration
//! applied again runs the up file, each in one transaction as the migrator
//! runs them.
//!
//! The tests write the columns with their own statements; the tests of the
//! verbs that write them are with the verbs.

use std::time::{Duration, Instant};

use pplx_space_db_test_fixtures::{pg_test_db, pg_test_db_with_max_connections};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

use crate::bind_state_schema_tests::{
    CHECK_VIOLATION, DEPENDENT_OBJECTS_STILL_EXIST, LOCK_NOT_AVAILABLE, OBJECT_IN_USE, added,
    catalog, migrate, new_volume, refusal, refused_by, set_state, state, volume_count,
};
use crate::in_use_tests::{new_sandbox, wait_until_blocked};

const UP: &str =
    include_str!("../../../../../db/postgres/20261223085328_volume_filesystem_owner.up.sql");
const DOWN: &str =
    include_str!("../../../../../db/postgres/20261223085328_volume_filesystem_owner.down.sql");

const OWNER_CHECK: &str = "volumes_owner_check";
const DUPLICATE_COLUMN: &str = "42701";

/// The greatest uid and gid: 32 bits without a sign.
const MAX_ID: i64 = 4_294_967_295;

/// The uid and the gid of the owner of the file system, as the row holds
/// them.
type Owner = (Option<i64>, Option<i64>);

const NO_OWNER: Owner = (None, None);
const SOME_OWNER: Owner = (Some(1000), Some(1001));

/// What these tests change of a volume: its owner, whether its file system
/// is made, and the sandbox it is bound to.
type Row = (Owner, bool, Option<Uuid>);

async fn row(pool: &PgPool, id: Uuid) -> TestResult<Row> {
    let (uid, gid, formatted, sandbox_id) = sqlx::query_as(sql!(
        "SELECT owner_uid, owner_gid, formatted_at IS NOT NULL, bound_sandbox_id
           FROM volumes
          WHERE id = $1"
    ))
    .bind(id)
    .fetch_one(pool)
    .await?;
    Ok(((uid, gid), formatted, sandbox_id))
}

async fn set_owner(pool: &PgPool, id: Uuid, owner: Owner) -> Result<(), sqlx::Error> {
    sqlx::query(sql!(
        "UPDATE volumes SET owner_uid = $2, owner_gid = $3 WHERE id = $1"
    ))
    .bind(id)
    .bind(owner.0)
    .bind(owner.1)
    .execute(pool)
    .await
    .map(|_| ())
}

async fn set_formatted(pool: &PgPool, id: Uuid, formatted: bool) -> Result<(), sqlx::Error> {
    sqlx::query(sql!(
        "UPDATE volumes SET formatted_at = CASE WHEN $2 THEN now() END WHERE id = $1"
    ))
    .bind(id)
    .bind(formatted)
    .execute(pool)
    .await
    .map(|_| ())
}

/// A new volume that is attaching in a sandbox, with no file system.
async fn bound_volume(pool: &PgPool) -> TestResult<(Uuid, Uuid)> {
    let id = new_volume(pool).await?;
    let sandbox_id = new_sandbox(pool).await?;
    set_state(pool, id, Some("attaching"), Some(sandbox_id), None).await?;
    Ok((id, sandbox_id))
}

/// A volume that a release without the new columns inserts has no owner:
/// the store's insert names neither column.
#[tokio::test]
async fn a_new_volume_has_no_owner_of_a_file_system() -> TestResult {
    let db = pg_test_db().await?;
    let id = new_volume(&db.pool).await?;
    assert_eq!(row(&db.pool, id).await?, (NO_OWNER, false, None));
    Ok(())
}

/// The uid and the gid are both set or both empty. A write of one of them
/// is refused by the `CHECK` and stores nothing, on a volume in use and on
/// a free one with a file system. Each holds every value of 32 bits without
/// a sign.
#[tokio::test]
async fn the_uid_and_the_gid_of_an_owner_are_both_set_or_both_empty() -> TestResult {
    let db = pg_test_db().await?;
    let (bound, _) = bound_volume(&db.pool).await?;
    let free = new_volume(&db.pool).await?;
    set_formatted(&db.pool, free, true).await?;

    for id in [bound, free] {
        for half in [(Some(1000), None), (None, Some(1001))] {
            let before = row(&db.pool, id).await?;
            let error = set_owner(&db.pool, id, half)
                .await
                .expect_err("half an owner was stored");
            assert_eq!(refusal(&error), refused_by(OWNER_CHECK, CHECK_VIOLATION));
            assert_eq!(row(&db.pool, id).await?, before, "{half:?}");
        }
        for whole in [
            SOME_OWNER,
            (Some(0), Some(MAX_ID)),
            (Some(MAX_ID), Some(0)),
            NO_OWNER,
        ] {
            set_owner(&db.pool, id, whole).await?;
            assert_eq!(row(&db.pool, id).await?.0, whole);
        }
    }
    Ok(())
}

/// A volume that is bound to no sandbox and has no file system has no
/// owner. The `CHECK` refuses each write that would leave one, and the row
/// stays as it was:
///
/// - an owner on such a volume;
/// - a volume in use, with an owner and no file system, made free;
/// - a free volume with an owner whose file system is taken away.
///
/// A volume in use has an owner before its file system is made, and a
/// volume with a file system keeps its owner when it is free.
#[tokio::test]
async fn a_free_volume_without_a_file_system_has_no_owner() -> TestResult {
    let db = pg_test_db().await?;
    let refused = refused_by(OWNER_CHECK, CHECK_VIOLATION);

    let free = new_volume(&db.pool).await?;
    let error = set_owner(&db.pool, free, SOME_OWNER)
        .await
        .expect_err("a free volume without a file system got an owner");
    assert_eq!(refusal(&error), refused);
    assert_eq!(row(&db.pool, free).await?, (NO_OWNER, false, None));

    let (bound, sandbox_id) = bound_volume(&db.pool).await?;
    set_owner(&db.pool, bound, SOME_OWNER).await?;
    let in_use = (SOME_OWNER, false, Some(sandbox_id));
    assert_eq!(row(&db.pool, bound).await?, in_use);
    let error = set_state(&db.pool, bound, Some("available"), None, None)
        .await
        .expect_err("a volume without a file system was freed with its owner");
    assert_eq!(refusal(&error), refused);
    assert_eq!(row(&db.pool, bound).await?, in_use);
    assert_eq!(state(&db.pool, bound).await?.0, "attaching");

    set_formatted(&db.pool, bound, true).await?;
    set_state(&db.pool, bound, Some("available"), None, None).await?;
    assert_eq!(row(&db.pool, bound).await?, (SOME_OWNER, true, None));
    let error = set_formatted(&db.pool, bound, false)
        .await
        .expect_err("a free volume lost its file system and kept the owner");
    assert_eq!(refusal(&error), refused);
    assert_eq!(row(&db.pool, bound).await?, (SOME_OWNER, true, None));

    set_owner(&db.pool, bound, NO_OWNER).await?;
    set_formatted(&db.pool, bound, false).await?;
    assert_eq!(row(&db.pool, bound).await?, (NO_OWNER, false, None));
    Ok(())
}

/// What the migration adds is exactly two columns of `volumes` and one
/// `CHECK`, which names no state word. The down removes exactly that and
/// keeps the volumes; the up brings the same catalog back, and every volume
/// that was there has no owner.
#[tokio::test]
async fn the_down_and_the_up_change_only_the_owner_of_the_file_system() -> TestResult {
    let db = pg_test_db().await?;
    let kept = new_volume(&db.pool).await?;
    let with = catalog(&db.pool).await?;

    migrate(&db.pool, DOWN).await?;
    let without = catalog(&db.pool).await?;
    let [relations, columns, constraints] =
        [0, 1, 2].map(|part| added(&with[part], &without[part]));
    assert_eq!(relations, Vec::<String>::new());
    assert_eq!(
        columns,
        [
            "volumes.owner_gid bigint YES -",
            "volumes.owner_uid bigint YES -",
        ]
    );
    assert_eq!(
        constraints,
        [
            "volumes.volumes_owner_check CHECK ((((owner_uid IS NULL) = (owner_gid IS NULL)) AND \
             ((owner_uid IS NULL) OR (bound_sandbox_id IS NOT NULL) OR (formatted_at IS NOT \
             NULL)))) NOT VALID",
        ]
    );
    // The down removed nothing else: all that it left was there before.
    for part in 0..3 {
        assert_eq!(added(&without[part], &with[part]), Vec::<String>::new());
        assert_eq!(
            without[part].len() + added(&with[part], &without[part]).len(),
            with[part].len()
        );
    }
    assert_eq!(volume_count(&db.pool).await?, 1);

    migrate(&db.pool, UP).await?;
    assert_eq!(catalog(&db.pool).await?, with);
    assert_eq!(row(&db.pool, kept).await?, (NO_OWNER, false, None));
    Ok(())
}

/// The down refuses, with `object_in_use`, while one volume has an owner,
/// and it says how many there are. It refuses before it takes a lock:
/// another session holds one here that the down's LOCK TABLE would wait
/// for. A refused down leaves the columns, the `CHECK` and the rows. Once
/// no volume has an owner the down runs.
#[tokio::test]
async fn the_down_refuses_while_a_volume_has_an_owner() -> TestResult {
    let db = pg_test_db_with_max_connections(4).await?;
    let (id, sandbox_id) = bound_volume(&db.pool).await?;
    set_owner(&db.pool, id, SOME_OWNER).await?;
    let with = catalog(&db.pool).await?;

    let mut reader = db.pool.begin().await?;
    sqlx::query(sql!("LOCK TABLE volumes IN ACCESS SHARE MODE"))
        .execute(&mut *reader)
        .await?;
    let error = migrate(&db.pool, DOWN)
        .await
        .expect_err("the down ran over a volume with an owner");
    reader.rollback().await?;
    assert_eq!(refusal(&error).0, OBJECT_IN_USE, "{error}");
    assert!(
        error.to_string().contains("while 1 volume(s) have one"),
        "{error}"
    );
    assert_eq!(
        row(&db.pool, id).await?,
        (SOME_OWNER, false, Some(sandbox_id))
    );
    assert_eq!(catalog(&db.pool).await?, with);

    set_owner(&db.pool, id, NO_OWNER).await?;
    migrate(&db.pool, DOWN).await?;
    assert_ne!(catalog(&db.pool).await?, with);
    assert_eq!(volume_count(&db.pool).await?, 1);
    assert_eq!(state(&db.pool, id).await?.1, Some(sandbox_id));
    Ok(())
}

/// An owner that is written while the down waits for its table lock is
/// still refused: the down checks again under the lock. The writer here has
/// changed the row but not committed when the down makes its first check,
/// and commits once the down waits.
#[tokio::test]
async fn the_down_refuses_an_owner_written_while_it_waited_for_its_lock() -> TestResult {
    let db = pg_test_db_with_max_connections(4).await?;
    let (id, sandbox_id) = bound_volume(&db.pool).await?;
    let with = catalog(&db.pool).await?;
    let mut writer = db.pool.begin().await?;
    sqlx::query(sql!(
        "UPDATE volumes SET owner_uid = 1000, owner_gid = 1001 WHERE id = $1"
    ))
    .bind(id)
    .execute(&mut *writer)
    .await?;

    let pool = db.pool.clone();
    let down = tokio::spawn(async move { migrate(&pool, DOWN).await });
    let seen = wait_until_blocked(&mut *writer, || down.is_finished()).await;
    // The writer ends before any assert, so a failure leaves no blocked task.
    writer.commit().await?;
    let down = down.await?;
    assert_eq!(seen, Ok(()), "the down did not wait for the writer");

    let error = down.expect_err("the down ran over a volume with an owner");
    assert_eq!(refusal(&error).0, OBJECT_IN_USE, "{error}");
    assert!(
        error.to_string().contains("while 1 volume(s) have one"),
        "{error}"
    );
    assert_eq!(
        row(&db.pool, id).await?,
        (SOME_OWNER, false, Some(sandbox_id))
    );
    assert_eq!(catalog(&db.pool).await?, with);
    Ok(())
}

/// The down and the up each wait one second for a lock and then fail with
/// `lock_not_available`, and a failed one changes nothing. A reader's lock
/// on `volumes` is enough to make both wait.
#[tokio::test]
async fn the_down_and_the_up_of_the_owner_give_up_on_a_lock_after_one_second() -> TestResult {
    let db = pg_test_db_with_max_connections(4).await?;
    let with = catalog(&db.pool).await?;
    for (file, name) in [(DOWN, "down"), (UP, "up")] {
        let before = catalog(&db.pool).await?;
        let mut reader = db.pool.begin().await?;
        sqlx::query(sql!("LOCK TABLE volumes IN ACCESS SHARE MODE"))
            .execute(&mut *reader)
            .await?;
        let started = Instant::now();
        let error = migrate(&db.pool, file).await.expect_err(name);
        let waited = started.elapsed();
        reader.rollback().await?;
        assert_eq!(refusal(&error).0, LOCK_NOT_AVAILABLE, "{name}: {error}");
        assert!(waited >= Duration::from_millis(900), "{name}: {waited:?}");
        assert!(waited < Duration::from_secs(4), "{name}: {waited:?}");
        assert_eq!(catalog(&db.pool).await?, before, "{name}");

        migrate(&db.pool, file).await?;
        assert_ne!(catalog(&db.pool).await?, before, "{name}");
    }
    assert_eq!(catalog(&db.pool).await?, with);
    Ok(())
}

/// A migration file is all or none: the migrator runs it in one transaction.
/// The down that fails after its two checks and its lock, and the up that
/// fails at its second column, leave the catalog and the volumes as they
/// were.
///
/// The down fails here because a view, as a later migration could add it,
/// reads the uid; it runs once the view is gone. The up fails because a
/// column with the name of the gid exists.
#[tokio::test]
async fn a_down_or_an_up_of_the_owner_that_fails_changes_nothing() -> TestResult {
    let db = pg_test_db().await?;
    let kept = new_volume(&db.pool).await?;
    let with = catalog(&db.pool).await?;

    sqlx::query(sql!(
        "CREATE VIEW later_volume_owners AS SELECT id, owner_uid FROM volumes"
    ))
    .execute(&db.pool)
    .await?;
    let with_later = catalog(&db.pool).await?;
    let error = migrate(&db.pool, DOWN)
        .await
        .expect_err("the down ran under a view that reads the uid");
    assert_eq!(refusal(&error).0, DEPENDENT_OBJECTS_STILL_EXIST, "{error}");
    assert_eq!(catalog(&db.pool).await?, with_later);

    sqlx::query(sql!("DROP VIEW later_volume_owners"))
        .execute(&db.pool)
        .await?;
    assert_eq!(catalog(&db.pool).await?, with);
    migrate(&db.pool, DOWN).await?;

    sqlx::query(sql!("ALTER TABLE volumes ADD COLUMN owner_gid TEXT"))
        .execute(&db.pool)
        .await?;
    let without = catalog(&db.pool).await?;
    let error = migrate(&db.pool, UP)
        .await
        .expect_err("the up ran over a column with the name of its own");
    assert_eq!(refusal(&error).0, DUPLICATE_COLUMN, "{error}");
    assert_eq!(catalog(&db.pool).await?, without);
    assert_eq!(volume_count(&db.pool).await?, 1);

    sqlx::query(sql!("ALTER TABLE volumes DROP COLUMN owner_gid"))
        .execute(&db.pool)
        .await?;
    migrate(&db.pool, UP).await?;
    assert_eq!(catalog(&db.pool).await?, with);
    assert_eq!(row(&db.pool, kept).await?, (NO_OWNER, false, None));
    Ok(())
}
