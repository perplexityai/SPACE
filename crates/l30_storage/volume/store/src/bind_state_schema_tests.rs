//! The schema that the `volume_bind_state` migration adds, tested with the
//! migration's own two files: the four new columns of `volumes` and their
//! constraints, the `volume_mounts` table and its keys, the plans of the
//! reads by volume and by sandbox, and the guarded down.
//!
//! Each test gets a database of its own that is migrated to the newest
//! version, so the migration is already applied there. A test that needs the
//! schema of before runs the down file, and one that needs the migration
//! applied again runs the up file, each in one transaction as the migrator
//! runs them.
//!
//! A later migration can add a table whose rows point at the sandbox that a
//! volume is bound to, or a `CHECK` of `volumes` that reads a column of this
//! migration. The down of that migration runs before this one's, so a test
//! that runs this down to its end first removes such a table and such a
//! `CHECK` ([`drop_later_tables`], [`drop_later_checks`]). The same holds for
//! a foreign key and an index of `volumes` on the bound sandbox
//! ([`drop_later_keys`]).
//!
//! No verb of the store writes a state or a mount row yet, so the tests write
//! them with their own statements.
//!
//! The tests of the migration after this one use the helpers of this file.

use std::time::{Duration, Instant};

use pplx_space_accounts::{OrgId, UserId};
use pplx_space_db_test_fixtures::plan::{PLAN_CACHE_MODES, explain_prepared};
use pplx_space_db_test_fixtures::{
    SEED_ORG_ID, SEED_USER_ID, pg_test_db, pg_test_db_with_max_connections,
};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

use crate::in_use_tests::{new_sandbox, wait_until_blocked};
use crate::{NewVolume, insert_volume};

const UP: &str = include_str!("../../../../../db/postgres/20261222214847_volume_bind_state.up.sql");
const DOWN: &str =
    include_str!("../../../../../db/postgres/20261222214847_volume_bind_state.down.sql");

pub(super) const CHECK_VIOLATION: &str = "23514";
const NOT_NULL_VIOLATION: &str = "23502";
pub(super) const FOREIGN_KEY_VIOLATION: &str = "23503";
pub(super) const UNIQUE_VIOLATION: &str = "23505";
pub(super) const OBJECT_IN_USE: &str = "55006";
pub(super) const DEPENDENT_OBJECTS_STILL_EXIST: &str = "2BP01";
pub(super) const DUPLICATE_TABLE: &str = "42P07";
pub(super) const LOCK_NOT_AVAILABLE: &str = "55P03";
const DIVISION_BY_ZERO: &str = "22012";

/// Run one migration file as the migrator does: all of it in one transaction.
///
/// A file that fails is rolled back here, and its error is returned only
/// after the server has answered the rollback. PostgreSQL sends the error of
/// a statement before it frees the locks of the failed transaction, and a
/// transaction that is only dropped is rolled back later, so without the
/// answer a test could run its next file while a lock of the failed one is
/// still held. A file that takes a lock with `NOWAIT` then fails on it.
pub(super) async fn migrate(pool: &PgPool, file: &'static str) -> Result<(), sqlx::Error> {
    let mut tx = pool.begin().await?;
    match sqlx::raw_sql(sqlx::AssertSqlSafe(file))
        .execute(&mut *tx)
        .await
    {
        Ok(_) => tx.commit().await,
        Err(of_the_file) => {
            tx.rollback().await?;
            Err(of_the_file)
        }
    }
}

/// Remove every `CHECK` of `volumes` that a migration after the bind state
/// added: every one but the two of the bind state that reads the bound
/// sandbox or whether the file system is made. A migration that adds such a
/// `CHECK` removes it in its own down, which runs before the down of the
/// migration that added the column. Without that order PostgreSQL drops the
/// `CHECK` with the column and says nothing.
pub(super) async fn drop_later_checks(pool: &PgPool) -> Result<(), sqlx::Error> {
    sqlx::query(sql!(
        "DO $$
         DECLARE
             later NAME;
         BEGIN
             FOR later IN
                 SELECT c.conname
                   FROM pg_constraint c
                  WHERE c.conrelid = 'volumes'::REGCLASS
                    AND c.contype = 'c'
                    AND c.conname NOT IN
                        ('volumes_bound_sandbox_id_check', 'volumes_failure_reason_check')
                    AND EXISTS (SELECT 1
                                  FROM pg_attribute a
                                 WHERE a.attrelid = c.conrelid
                                   AND a.attnum = ANY (c.conkey)
                                   AND a.attname IN ('bound_sandbox_id', 'formatted_at'))
             LOOP
                 EXECUTE format('ALTER TABLE volumes DROP CONSTRAINT %I', later);
             END LOOP;
         END;
         $$"
    ))
    .execute(pool)
    .await
    .map(|_| ())
}

/// Remove every foreign key of `volumes` on the bound sandbox, and every
/// index of `volumes` on it or on the latest operation but the key of the
/// bind state, that a migration after the bind state added. Such a migration
/// removes them in its own down, which runs before the down of the migration
/// that added the column. Without that order PostgreSQL drops them with the
/// column and says nothing.
async fn drop_later_keys(pool: &PgPool) -> Result<(), sqlx::Error> {
    sqlx::query(sql!(
        "DO $$
         DECLARE
             later NAME;
         BEGIN
             FOR later IN
                 SELECT c.conname
                   FROM pg_constraint c
                   JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = ANY (c.conkey)
                  WHERE c.conrelid = 'volumes'::REGCLASS
                    AND c.contype = 'f'
                    AND a.attname = 'bound_sandbox_id'
             LOOP
                 EXECUTE format('ALTER TABLE volumes DROP CONSTRAINT %I', later);
             END LOOP;
             FOR later IN
                 SELECT i.indexrelid::REGCLASS::NAME
                   FROM pg_index i
                  WHERE i.indrelid = 'volumes'::REGCLASS
                    AND i.indexrelid <> 'volumes_id_bound_sandbox_id_key'::REGCLASS
                    AND EXISTS (SELECT 1
                                  FROM pg_attribute a
                                 WHERE a.attrelid = i.indrelid
                                   AND a.attnum = ANY (i.indkey::INT2[])
                                   AND a.attname IN ('bound_sandbox_id', 'latest_operation_id'))
             LOOP
                 EXECUTE format('DROP INDEX %I', later);
             END LOOP;
         END;
         $$"
    ))
    .execute(pool)
    .await
    .map(|_| ())
}

/// One index can have both columns that [`drop_later_keys`] looks for. It is
/// dropped once.
#[tokio::test]
async fn a_later_index_on_both_columns_is_dropped_once() -> TestResult {
    let db = pg_test_db().await?;
    sqlx::query(sql!(
        "CREATE INDEX later_volumes_two_columns_idx
             ON volumes (bound_sandbox_id, latest_operation_id)"
    ))
    .execute(&db.pool)
    .await?;
    drop_later_keys(&db.pool).await?;
    let gone: bool = sqlx::query_scalar(sql!(
        "SELECT to_regclass('later_volumes_two_columns_idx') IS NULL"
    ))
    .fetch_one(&db.pool)
    .await?;
    assert!(gone, "the helper left the index");
    Ok(())
}

/// Remove every table, other than `volume_mounts`, that has a foreign key to
/// the sandbox that a volume is bound to, every later `CHECK`
/// ([`drop_later_checks`]) and every later key of `volumes` on the bound
/// sandbox ([`drop_later_keys`]). A migration after this one that adds such
/// a table removes it in its own down, which runs before this one's.
async fn drop_later_tables(pool: &PgPool) -> Result<(), sqlx::Error> {
    drop_later_checks(pool).await?;
    drop_later_keys(pool).await?;
    sqlx::query(sql!(
        "DO $$
         DECLARE
             later REGCLASS;
         BEGIN
             FOR later IN
                 SELECT DISTINCT conrelid::REGCLASS
                   FROM pg_constraint
                  WHERE contype = 'f'
                    AND conindid = 'volumes_id_bound_sandbox_id_key'::REGCLASS
                    AND conrelid <> 'volume_mounts'::REGCLASS
             LOOP
                 EXECUTE format('DROP TABLE %s', later);
             END LOOP;
         END;
         $$"
    ))
    .execute(pool)
    .await
    .map(|_| ())
}

/// The SQLSTATE of a database error and the constraint that it names.
pub(super) fn refusal(error: &sqlx::Error) -> (String, Option<String>) {
    let Some(error) = error.as_database_error() else {
        panic!("not an error of the database: {error}");
    };
    (
        error
            .code()
            .map(|code| code.into_owned())
            .unwrap_or_default(),
        error.constraint().map(str::to_owned),
    )
}

pub(super) fn refused_by(constraint: &str, sqlstate: &str) -> (String, Option<String>) {
    (sqlstate.to_owned(), Some(constraint.to_owned()))
}

/// Insert a volume with the store's own verb, which names none of the new
/// columns.
pub(super) async fn new_volume(pool: &PgPool) -> TestResult<Uuid> {
    let volume = NewVolume {
        id: Uuid::now_v7(),
        org_id: OrgId::from_uuid(SEED_ORG_ID),
        user_id: UserId::from_uuid(SEED_USER_ID),
        tenant_id: None,
        created_by: None,
        limit_mib: 1024,
    };
    insert_volume(pool, &volume).await?;
    Ok(volume.id)
}

/// What the four new columns of a volume hold: the state, the bound sandbox,
/// the latest operation and the failure reason.
type Bind = (String, Option<Uuid>, Option<Uuid>, Option<String>);

pub(super) fn available() -> Bind {
    ("available".to_owned(), None, None, None)
}

pub(super) async fn set_state(
    pool: &PgPool,
    id: Uuid,
    state: Option<&str>,
    sandbox_id: Option<Uuid>,
    failure_reason: Option<&str>,
) -> Result<(), sqlx::Error> {
    sqlx::query(sql!(
        "UPDATE volumes SET bind_state = $2, bound_sandbox_id = $3, failure_reason = $4
          WHERE id = $1"
    ))
    .bind(id)
    .bind(state)
    .bind(sandbox_id)
    .bind(failure_reason)
    .execute(pool)
    .await
    .map(|_| ())
}

pub(super) async fn state(pool: &PgPool, id: Uuid) -> TestResult<Bind> {
    Ok(sqlx::query_as(sql!(
        "SELECT bind_state, bound_sandbox_id, latest_operation_id, failure_reason
           FROM volumes WHERE id = $1"
    ))
    .bind(id)
    .fetch_one(pool)
    .await?)
}

/// Insert the rows of the sandboxes 1 to `rows` of the index tests, each
/// started, of the seed user in the seed organization.
pub(super) async fn insert_sandboxes(pool: &PgPool, rows: i64) -> TestResult {
    sqlx::query(sql!(
        "INSERT INTO sandboxes (id, user_id, org_id, lifecycle, network_policy_generation)
         SELECT ('00000000-0000-7000-9000-' || lpad(to_hex(n), 12, '0'))::uuid, $1, $2,
                'started', 1
           FROM generate_series(1, $3) n"
    ))
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(rows)
    .execute(pool)
    .await?;
    Ok(())
}

/// A new volume that is attached to `sandbox_id`, with no mount row yet.
pub(super) async fn attached_volume(pool: &PgPool, sandbox_id: Uuid) -> TestResult<Uuid> {
    let id = new_volume(pool).await?;
    set_state(pool, id, Some("attached"), Some(sandbox_id), None).await?;
    Ok(id)
}

async fn insert_mount(
    pool: &PgPool,
    volume_id: Uuid,
    org_id: Uuid,
    sandbox_id: Uuid,
    path: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(sql!(
        "INSERT INTO volume_mounts (volume_id, org_id, sandbox_id, path, access, operation_id)
         VALUES ($1, $2, $3, $4, 'write', $5)"
    ))
    .bind(volume_id)
    .bind(org_id)
    .bind(sandbox_id)
    .bind(path)
    .bind(Uuid::now_v7())
    .execute(pool)
    .await
    .map(|_| ())
}

async fn mount_count(pool: &PgPool) -> TestResult<i64> {
    Ok(
        sqlx::query_scalar(sql!("SELECT COUNT(*) FROM volume_mounts"))
            .fetch_one(pool)
            .await?,
    )
}

pub(super) async fn volume_count(pool: &PgPool) -> TestResult<i64> {
    Ok(sqlx::query_scalar(sql!("SELECT COUNT(*) FROM volumes"))
        .fetch_one(pool)
        .await?)
}

/// Every table, index and view of the public schema, every column, and every
/// constraint, each as one line of text, so that a change to another table
/// shows up too. A column's line leaves out its position, and the columns of
/// a table are in the order of their names: a column that is dropped and
/// added again gets a new position, behind the columns that a later
/// migration added. The tables and the constraints are in byte order.
pub(super) async fn catalog(pool: &PgPool) -> TestResult<[Vec<String>; 3]> {
    let mut relations: Vec<String> = sqlx::query_scalar(sql!(
        "SELECT (c.relname || ' ' || c.relkind::text)::text
           FROM pg_class c
          WHERE c.relnamespace = 'public'::regnamespace"
    ))
    .fetch_all(pool)
    .await?;
    relations.sort();
    let columns = sqlx::query_scalar(sql!(
        "SELECT (table_name || '.' || column_name || ' ' || data_type || ' ' || is_nullable
                 || ' ' || COALESCE(column_default, '-'))::text
           FROM information_schema.columns
          WHERE table_schema = 'public'
          ORDER BY table_name::text COLLATE \"C\", column_name::text COLLATE \"C\""
    ))
    .fetch_all(pool)
    .await?;
    // PostgreSQL 18 also lists NOT NULL as constraints; the columns' lines
    // already say which are.
    let mut constraints: Vec<String> = sqlx::query_scalar(sql!(
        "SELECT (conrelid::regclass::text || '.' || conname || ' ' || pg_get_constraintdef(oid))::text
           FROM pg_constraint
          WHERE connamespace = 'public'::regnamespace
            AND contype <> 'n'"
    ))
    .fetch_all(pool)
    .await?;
    constraints.sort();
    Ok([relations, columns, constraints])
}

/// The lines of `with` that `without` does not have, in the order of `with`.
pub(super) fn added(with: &[String], without: &[String]) -> Vec<String> {
    with.iter()
        .filter(|line| !without.contains(line))
        .cloned()
        .collect()
}

/// A file that fails while it holds a lock on `sandboxes`, a lock on
/// `volumes` and 5000 locks more. The more locks a failed transaction holds,
/// the longer the server takes to free them after it has sent the error, and
/// with these the test meets that time: with 2000 it did not. The lock table
/// of the test server holds more than twice as many.
const FAILS_UNDER_ITS_LOCKS: &str = "
    LOCK TABLE sandboxes IN ACCESS EXCLUSIVE MODE;
    LOCK TABLE volumes IN ACCESS EXCLUSIVE MODE;
    SELECT count(pg_advisory_xact_lock(key)) FROM generate_series(1, 5000) AS key;
    SELECT 1 / 0;
";

/// The two table locks of [`FAILS_UNDER_ITS_LOCKS`], each taken only if it
/// is free.
const TAKES_THE_TWO_LOCKS_AT_ONCE: &str = "
    LOCK TABLE sandboxes IN ACCESS EXCLUSIVE MODE NOWAIT;
    LOCK TABLE volumes IN ACCESS EXCLUSIVE MODE NOWAIT;
";

/// When [`migrate`] returns the error of a file that failed, the server
/// holds no lock of that file: a second connection takes the file's two
/// table locks with `NOWAIT`, in each of 200 rounds. The error is the
/// file's own.
#[tokio::test]
async fn a_failed_file_holds_no_lock_when_its_error_is_returned() -> TestResult {
    let db = pg_test_db_with_max_connections(2).await?;
    for round in 0..200 {
        let mut second = db.pool.begin().await?;
        let error = migrate(&db.pool, FAILS_UNDER_ITS_LOCKS)
            .await
            .expect_err("a file that divides by zero ran");
        assert_eq!(
            refusal(&error).0,
            DIVISION_BY_ZERO,
            "round {round}: {error}"
        );
        let taken = sqlx::raw_sql(sqlx::AssertSqlSafe(TAKES_THE_TWO_LOCKS_AT_ONCE))
            .execute(&mut *second)
            .await;
        second.rollback().await?;
        assert!(
            taken.is_ok(),
            "round {round}: a lock of the failed file is still held: {taken:?}"
        );
    }
    Ok(())
}

/// A volume that a release without the new columns inserts is available, with
/// no sandbox, no operation and no failure reason: the store's insert names
/// none of the four columns.
#[tokio::test]
async fn a_new_volume_is_available_and_bound_to_nothing() -> TestResult {
    let db = pg_test_db().await?;
    let id = new_volume(&db.pool).await?;
    assert_eq!(state(&db.pool, id).await?, available());
    Ok(())
}

/// The state is never NULL, and the database does not list its words: the
/// store's type holds the set, so a word that only a later release knows is
/// stored like the others. A refused write leaves the row as it was.
#[tokio::test]
async fn the_bind_state_is_never_null_and_the_database_does_not_list_its_words() -> TestResult {
    let db = pg_test_db().await?;
    let id = new_volume(&db.pool).await?;
    let sandbox = new_sandbox(&db.pool).await?;
    for word in ["attaching", "attached", "detaching"] {
        set_state(&db.pool, id, Some(word), Some(sandbox), None).await?;
        let stored: Bind = (word.to_owned(), Some(sandbox), None, None);
        assert_eq!(state(&db.pool, id).await?, stored);
    }
    set_state(&db.pool, id, Some("available"), None, None).await?;
    assert_eq!(state(&db.pool, id).await?, available());
    set_state(
        &db.pool,
        id,
        Some("failed_bound"),
        Some(sandbox),
        Some("mount_failed"),
    )
    .await?;
    let failed: Bind = (
        "failed_bound".to_owned(),
        Some(sandbox),
        None,
        Some("mount_failed".to_owned()),
    );
    assert_eq!(state(&db.pool, id).await?, failed);

    let error = set_state(&db.pool, id, None, Some(sandbox), None)
        .await
        .expect_err("NULL");
    assert_eq!(refusal(&error).0, NOT_NULL_VIOLATION);
    assert_eq!(state(&db.pool, id).await?, failed);
    Ok(())
}

/// A volume has a bound sandbox if and only if it is not available. A
/// refused write leaves the row as it was.
#[tokio::test]
async fn a_volume_has_a_bound_sandbox_if_and_only_if_it_is_not_available() -> TestResult {
    let db = pg_test_db().await?;
    let id = new_volume(&db.pool).await?;
    let sandbox = new_sandbox(&db.pool).await?;
    let refused = [
        ("available", Some(sandbox), None),
        ("attaching", None, None),
        ("attached", None, None),
        ("failed_bound", None, Some("mount_failed")),
    ];
    for (word, sandbox_id, reason) in refused {
        let error = set_state(&db.pool, id, Some(word), sandbox_id, reason)
            .await
            .expect_err(word);
        assert_eq!(
            refusal(&error),
            refused_by("volumes_bound_sandbox_id_check", CHECK_VIOLATION),
            "{word} with {sandbox_id:?}"
        );
        assert_eq!(state(&db.pool, id).await?, available(), "{word}");
    }
    Ok(())
}

/// A volume has a failure reason if and only if it is `failed_bound`. A
/// refused write leaves the row as it was.
#[tokio::test]
async fn a_failure_reason_is_set_if_and_only_if_the_volume_is_failed_bound() -> TestResult {
    let db = pg_test_db().await?;
    let id = new_volume(&db.pool).await?;
    let sandbox = new_sandbox(&db.pool).await?;
    let refused = [
        ("failed_bound", Some(sandbox), None),
        ("available", None, Some("mount_failed")),
        ("attaching", Some(sandbox), Some("mount_failed")),
        ("attached", Some(sandbox), Some("mount_failed")),
    ];
    for (word, sandbox_id, reason) in refused {
        let error = set_state(&db.pool, id, Some(word), sandbox_id, reason)
            .await
            .expect_err(word);
        assert_eq!(
            refusal(&error),
            refused_by("volumes_failure_reason_check", CHECK_VIOLATION),
            "{word} with {reason:?}"
        );
        assert_eq!(state(&db.pool, id).await?, available(), "{word}");
    }
    Ok(())
}

/// A mount row names a volume together with that volume's organization. A row
/// for an unknown volume, or for the volume with another organization, is
/// refused and stores nothing.
#[tokio::test]
async fn a_mount_row_names_a_volume_and_its_organization() -> TestResult {
    let db = pg_test_db().await?;
    let sandbox = new_sandbox(&db.pool).await?;
    let volume = attached_volume(&db.pool, sandbox).await?;
    let strangers = [(Uuid::now_v7(), SEED_ORG_ID), (volume, Uuid::now_v7())];
    for (volume_id, org_id) in strangers {
        let error = insert_mount(&db.pool, volume_id, org_id, sandbox, "/data")
            .await
            .expect_err("a mount row of no volume");
        assert_eq!(
            refusal(&error),
            refused_by("volume_mounts_volume_id_org_id_fkey", FOREIGN_KEY_VIOLATION),
            "volume {volume_id} of organization {org_id}"
        );
        assert_eq!(mount_count(&db.pool).await?, 0);
    }
    insert_mount(&db.pool, volume, SEED_ORG_ID, sandbox, "/data").await?;
    assert_eq!(mount_count(&db.pool).await?, 1);
    Ok(())
}

/// A mount row belongs to the sandbox that its volume is bound to. A row for
/// another sandbox, or for a volume that is bound to none, is refused and
/// stores nothing. While a row exists the volume cannot be bound to another
/// sandbox or made available; once the rows are gone it can.
#[tokio::test]
async fn a_mount_row_belongs_to_the_sandbox_its_volume_is_bound_to() -> TestResult {
    const BOUND_SANDBOX: &str = "volume_mounts_volume_id_sandbox_id_fkey";
    let db = pg_test_db().await?;
    let sandbox = new_sandbox(&db.pool).await?;
    let other_sandbox = new_sandbox(&db.pool).await?;
    let bound = attached_volume(&db.pool, sandbox).await?;
    let free = new_volume(&db.pool).await?;

    for (volume_id, sandbox_id) in [(bound, other_sandbox), (free, sandbox)] {
        let error = insert_mount(&db.pool, volume_id, SEED_ORG_ID, sandbox_id, "/data")
            .await
            .expect_err("a mount row of a sandbox that the volume is not bound to");
        assert_eq!(
            refusal(&error),
            refused_by(BOUND_SANDBOX, FOREIGN_KEY_VIOLATION),
            "volume {volume_id} in sandbox {sandbox_id}"
        );
        assert_eq!(mount_count(&db.pool).await?, 0);
    }

    insert_mount(&db.pool, bound, SEED_ORG_ID, sandbox, "/data").await?;
    let attached = state(&db.pool, bound).await?;
    let moves = [
        (Some("attached"), Some(other_sandbox)),
        (Some("available"), None),
    ];
    for (word, sandbox_id) in moves {
        let error = set_state(&db.pool, bound, word, sandbox_id, None)
            .await
            .expect_err("a change of the bound sandbox under a mount row");
        assert_eq!(
            refusal(&error),
            refused_by(BOUND_SANDBOX, FOREIGN_KEY_VIOLATION),
            "to {sandbox_id:?}"
        );
        assert_eq!(state(&db.pool, bound).await?, attached, "to {sandbox_id:?}");
        assert_eq!(mount_count(&db.pool).await?, 1);
    }

    sqlx::query(sql!("DELETE FROM volume_mounts WHERE volume_id = $1"))
        .bind(bound)
        .execute(&db.pool)
        .await?;
    set_state(&db.pool, bound, Some("available"), None, None).await?;
    assert_eq!(state(&db.pool, bound).await?, available());
    Ok(())
}

/// The database itself refuses to delete a volume that has a mount row, and
/// deletes it once the row is gone.
#[tokio::test]
async fn a_volume_with_a_mount_row_cannot_be_deleted() -> TestResult {
    let db = pg_test_db().await?;
    let sandbox = new_sandbox(&db.pool).await?;
    let volume = attached_volume(&db.pool, sandbox).await?;
    insert_mount(&db.pool, volume, SEED_ORG_ID, sandbox, "/data").await?;

    let delete = sql!("DELETE FROM volumes WHERE id = $1");
    let error = sqlx::query(delete)
        .bind(volume)
        .execute(&db.pool)
        .await
        .expect_err("a delete of a mounted volume");
    // Both foreign keys of the mount row refuse it; which one the database
    // names first is its own choice.
    let (sqlstate, constraint) = refusal(&error);
    assert_eq!(sqlstate, FOREIGN_KEY_VIOLATION);
    assert!(
        [
            "volume_mounts_volume_id_org_id_fkey",
            "volume_mounts_volume_id_sandbox_id_fkey"
        ]
        .contains(&constraint.as_deref().unwrap_or_default()),
        "{constraint:?}"
    );
    assert_eq!(volume_count(&db.pool).await?, 1);
    assert_eq!(mount_count(&db.pool).await?, 1);

    sqlx::query(sql!("DELETE FROM volume_mounts WHERE volume_id = $1"))
        .bind(volume)
        .execute(&db.pool)
        .await?;
    let deleted = sqlx::query(delete).bind(volume).execute(&db.pool).await?;
    assert_eq!(deleted.rows_affected(), 1);
    assert_eq!(volume_count(&db.pool).await?, 0);
    Ok(())
}

/// A sandbox has at most one mount at a path, and a volume is at a path at
/// most once. One volume at two paths, two volumes in one sandbox, and the
/// same path in two sandboxes are all rows that the schema takes.
#[tokio::test]
async fn a_sandbox_has_at_most_one_mount_at_a_path() -> TestResult {
    let db = pg_test_db().await?;
    let sandbox = new_sandbox(&db.pool).await?;
    let other_sandbox = new_sandbox(&db.pool).await?;
    let first = attached_volume(&db.pool, sandbox).await?;
    let second = attached_volume(&db.pool, sandbox).await?;
    let elsewhere = attached_volume(&db.pool, other_sandbox).await?;
    insert_mount(&db.pool, first, SEED_ORG_ID, sandbox, "/data").await?;

    let refused = [
        (second, "volume_mounts_sandbox_id_path_key"),
        (first, "volume_mounts_pkey"),
    ];
    for (volume, constraint) in refused {
        let error = insert_mount(&db.pool, volume, SEED_ORG_ID, sandbox, "/data")
            .await
            .expect_err("a second mount at the path");
        assert_eq!(refusal(&error), refused_by(constraint, UNIQUE_VIOLATION));
        assert_eq!(mount_count(&db.pool).await?, 1);
    }

    let taken = [
        (first, sandbox, "/logs"),
        (second, sandbox, "/cache"),
        (elsewhere, other_sandbox, "/data"),
    ];
    for (volume, sandbox, path) in taken {
        insert_mount(&db.pool, volume, SEED_ORG_ID, sandbox, path).await?;
    }
    assert_eq!(mount_count(&db.pool).await?, 4);
    Ok(())
}

/// The mounts of one volume and the mounts of one sandbox are each read
/// through an index, with a custom and with a generic plan: among 400 mount
/// rows the read handles the one row it returns, not the table.
#[tokio::test]
async fn the_mounts_of_a_volume_and_of_a_sandbox_are_read_by_index() -> TestResult {
    const ROWS: i64 = 400;
    let db = pg_test_db().await?;
    insert_sandboxes(&db.pool, ROWS).await?;
    sqlx::query(sql!(
        "INSERT INTO volumes (id, org_id, user_id, limit_mib, bind_state, bound_sandbox_id)
         SELECT ('00000000-0000-7000-8000-' || lpad(to_hex(n), 12, '0'))::uuid, $1, $2, 1,
                'attached', ('00000000-0000-7000-9000-' || lpad(to_hex(n), 12, '0'))::uuid
           FROM generate_series(1, $3) n"
    ))
    .bind(SEED_ORG_ID)
    .bind(SEED_USER_ID)
    .bind(ROWS)
    .execute(&db.pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO volume_mounts (volume_id, org_id, sandbox_id, path, access, operation_id)
         SELECT v.id, v.org_id, v.bound_sandbox_id, '/data', 'write', v.id
           FROM volumes v"
    ))
    .execute(&db.pool)
    .await?;
    sqlx::query(sql!("ANALYZE volumes, volume_mounts"))
        .execute(&db.pool)
        .await?;
    assert_eq!(mount_count(&db.pool).await?, ROWS);

    let reads = [
        (
            "volume_id",
            "00000000-0000-7000-8000-0000000000c8",
            "volume_mounts_pkey",
        ),
        (
            "sandbox_id",
            "00000000-0000-7000-9000-0000000000c8",
            "volume_mounts_sandbox_id_path_key",
        ),
    ];
    for (column, id, index) in reads {
        let prepare = format!(
            "PREPARE plan_under_test(uuid) AS
             SELECT volume_id, sandbox_id, path, subpath, access, operation_id
               FROM volume_mounts WHERE {column} = $1"
        );
        let execute = format!("EXECUTE plan_under_test('{id}')");
        for plan_cache_mode in PLAN_CACHE_MODES {
            let plan = explain_prepared(&db.pool, &prepare, &execute, plan_cache_mode).await?;
            let outline = plan.outline();
            let handled = plan.rows_handled();
            // A plan whose rows didn't parse would pass any upper bound.
            assert!(handled >= 1.0, "by {column} ({plan_cache_mode}):{outline}");
            assert!(handled <= 2.0, "by {column} ({plan_cache_mode}):{outline}");
            assert!(
                outline.contains(&format!("using {index}")),
                "by {column} ({plan_cache_mode}):{outline}"
            );
        }
    }
    Ok(())
}

/// What the migration adds is exactly four columns of `volumes` with three
/// constraints, none of which lists the state words, and one index, and the `volume_mounts` table with its two
/// indexes and four constraints. The down removes exactly that and keeps the volumes; the up
/// brings the same catalog back and every volume that was there is available.
#[tokio::test]
async fn the_down_and_the_up_change_only_the_bind_state_and_keep_the_volumes() -> TestResult {
    let db = pg_test_db().await?;
    drop_later_tables(&db.pool).await?;
    let kept = new_volume(&db.pool).await?;
    let with = catalog(&db.pool).await?;

    migrate(&db.pool, DOWN).await?;
    let without = catalog(&db.pool).await?;
    let [relations, columns, constraints] =
        [0, 1, 2].map(|part| added(&with[part], &without[part]));
    assert_eq!(
        relations,
        [
            "volume_mounts r",
            "volume_mounts_pkey i",
            "volume_mounts_sandbox_id_path_key i",
            "volumes_id_bound_sandbox_id_key i",
        ]
    );
    assert_eq!(
        columns,
        [
            "volume_mounts.access text NO -",
            "volume_mounts.created_at timestamp with time zone NO now()",
            "volume_mounts.operation_id uuid NO -",
            "volume_mounts.org_id uuid NO -",
            "volume_mounts.path text NO -",
            "volume_mounts.sandbox_id uuid NO -",
            "volume_mounts.subpath text YES -",
            "volume_mounts.volume_id uuid NO -",
            "volumes.bind_state text NO 'available'::text",
            "volumes.bound_sandbox_id uuid YES -",
            "volumes.failure_reason text YES -",
            "volumes.latest_operation_id uuid YES -",
        ]
    );
    assert_eq!(
        constraints,
        [
            "volume_mounts.volume_mounts_pkey PRIMARY KEY (volume_id, path)",
            "volume_mounts.volume_mounts_sandbox_id_path_key UNIQUE (sandbox_id, path)",
            "volume_mounts.volume_mounts_volume_id_org_id_fkey FOREIGN KEY (volume_id, org_id) \
             REFERENCES volumes(id, org_id)",
            "volume_mounts.volume_mounts_volume_id_sandbox_id_fkey FOREIGN KEY (volume_id, \
             sandbox_id) REFERENCES volumes(id, bound_sandbox_id)",
            "volumes.volumes_bound_sandbox_id_check CHECK (((bound_sandbox_id IS NULL) = \
             (bind_state = 'available'::text))) NOT VALID",
            "volumes.volumes_failure_reason_check CHECK (((failure_reason IS NOT NULL) = \
             (bind_state = 'failed_bound'::text))) NOT VALID",
            "volumes.volumes_id_bound_sandbox_id_key UNIQUE (id, bound_sandbox_id)",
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
    let ids: Vec<Uuid> = sqlx::query_scalar(sql!("SELECT id FROM volumes"))
        .fetch_all(&db.pool)
        .await?;
    assert_eq!(ids, [kept]);

    migrate(&db.pool, UP).await?;
    assert_eq!(catalog(&db.pool).await?, with);
    assert_eq!(state(&db.pool, kept).await?, available());
    Ok(())
}

/// The down refuses, with `object_in_use`, while one volume is not available,
/// and it says how many there are. It refuses before it takes a lock: another
/// session holds one here that the down's LOCK TABLE would wait for. A
/// refused down leaves the columns, the table and the rows. Once every volume
/// is available the down runs.
#[tokio::test]
async fn the_down_refuses_while_a_volume_is_in_use() -> TestResult {
    const COUNT: &str = "while 1 volume(s) are not available";
    let db = pg_test_db_with_max_connections(4).await?;
    drop_later_tables(&db.pool).await?;
    let id = new_volume(&db.pool).await?;
    let sandbox = new_sandbox(&db.pool).await?;
    let in_use = [
        ("attaching", None),
        ("attached", None),
        ("failed_bound", Some("mount_failed")),
    ];
    for (word, reason) in in_use {
        set_state(&db.pool, id, Some(word), Some(sandbox), reason).await?;
        insert_mount(&db.pool, id, SEED_ORG_ID, sandbox, "/data").await?;
        let before = state(&db.pool, id).await?;

        let mut reader = db.pool.begin().await?;
        sqlx::query(sql!("LOCK TABLE volumes IN ACCESS SHARE MODE"))
            .execute(&mut *reader)
            .await?;
        let error = migrate(&db.pool, DOWN).await.expect_err(word);
        reader.rollback().await?;
        assert_eq!(refusal(&error).0, OBJECT_IN_USE, "{word}: {error}");
        assert!(error.to_string().contains(COUNT), "{word}: {error}");
        assert_eq!(state(&db.pool, id).await?, before, "{word}");
        assert_eq!(mount_count(&db.pool).await?, 1, "{word}");

        sqlx::query(sql!("DELETE FROM volume_mounts"))
            .execute(&db.pool)
            .await?;
        set_state(&db.pool, id, Some("available"), None, None).await?;
    }

    migrate(&db.pool, DOWN).await?;
    let table: Option<String> =
        sqlx::query_scalar(sql!("SELECT to_regclass('volume_mounts')::text"))
            .fetch_one(&db.pool)
            .await?;
    assert_eq!(table, None);
    assert_eq!(volume_count(&db.pool).await?, 1);
    Ok(())
}

/// A volume that is reserved while the down waits for its table lock is
/// still refused: the down checks again under the lock. The writer here has
/// changed the row but not committed when the down makes its first check,
/// and commits once the down waits for the writer's own lock. The test asks
/// which session the writer blocks, not which table is waited for: the test
/// databases are copies of one template, so a table has the same id in each,
/// and a wait in the database of another test is not this down's.
#[tokio::test]
async fn the_down_refuses_a_volume_reserved_while_it_waited_for_its_lock() -> TestResult {
    let db = pg_test_db_with_max_connections(4).await?;
    let id = new_volume(&db.pool).await?;
    let sandbox = new_sandbox(&db.pool).await?;
    let mut writer = db.pool.begin().await?;
    sqlx::query(sql!(
        "UPDATE volumes SET bind_state = 'attaching', bound_sandbox_id = $2 WHERE id = $1"
    ))
    .bind(id)
    .bind(sandbox)
    .execute(&mut *writer)
    .await?;

    let pool = db.pool.clone();
    let down = tokio::spawn(async move { migrate(&pool, DOWN).await });
    let seen = wait_until_blocked(&mut *writer, || down.is_finished()).await;
    // The writer ends before any assert, so a failure leaves no blocked task.
    writer.commit().await?;
    let down = down.await?;
    assert_eq!(seen, Ok(()), "the down did not wait for the writer");

    let error = down.expect_err("the down ran over a reserved volume");
    assert_eq!(refusal(&error).0, OBJECT_IN_USE, "{error}");
    assert!(
        error
            .to_string()
            .contains("while 1 volume(s) are not available"),
        "{error}"
    );
    assert_eq!(
        state(&db.pool, id).await?,
        ("attaching".to_owned(), Some(sandbox), None, None)
    );
    assert_eq!(mount_count(&db.pool).await?, 0);
    Ok(())
}

/// The down and the up each wait one second for a lock and then fail with
/// `lock_not_available`, and a failed one changes nothing. A reader's lock on
/// `volumes` is enough to make both wait.
#[tokio::test]
async fn the_down_and_the_up_give_up_on_a_lock_after_one_second() -> TestResult {
    let db = pg_test_db_with_max_connections(4).await?;
    drop_later_tables(&db.pool).await?;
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
/// The down that fails after it dropped `volume_mounts`, and the up that
/// fails after it added the columns, leave the catalog and the volumes as
/// they were.
///
/// The down fails here because a table, as a later migration could add it,
/// still points at the bound sandbox; it runs once that table is gone. The
/// up fails because a table with the name `volume_mounts` exists.
#[tokio::test]
async fn a_down_or_an_up_that_fails_between_two_statements_changes_nothing() -> TestResult {
    let db = pg_test_db().await?;
    drop_later_tables(&db.pool).await?;
    let kept = new_volume(&db.pool).await?;
    let with = catalog(&db.pool).await?;

    sqlx::query(sql!(
        "CREATE TABLE later_volume_rows (
             volume_id UUID NOT NULL,
             sandbox_id UUID NOT NULL,
             FOREIGN KEY (volume_id, sandbox_id) REFERENCES volumes (id, bound_sandbox_id)
         )"
    ))
    .execute(&db.pool)
    .await?;
    let with_later = catalog(&db.pool).await?;
    let error = migrate(&db.pool, DOWN)
        .await
        .expect_err("the down ran under a table that points at the bound sandbox");
    assert_eq!(refusal(&error).0, DEPENDENT_OBJECTS_STILL_EXIST, "{error}");
    assert_eq!(catalog(&db.pool).await?, with_later);
    assert_eq!(mount_count(&db.pool).await?, 0);
    assert_eq!(state(&db.pool, kept).await?, available());

    drop_later_tables(&db.pool).await?;
    assert_eq!(catalog(&db.pool).await?, with);
    migrate(&db.pool, DOWN).await?;

    sqlx::query(sql!("CREATE TABLE volume_mounts (id UUID)"))
        .execute(&db.pool)
        .await?;
    let without = catalog(&db.pool).await?;
    let error = migrate(&db.pool, UP)
        .await
        .expect_err("the up ran over a table with the name of its own");
    assert_eq!(refusal(&error).0, DUPLICATE_TABLE, "{error}");
    assert_eq!(catalog(&db.pool).await?, without);
    assert_eq!(volume_count(&db.pool).await?, 1);

    sqlx::query(sql!("DROP TABLE volume_mounts"))
        .execute(&db.pool)
        .await?;
    migrate(&db.pool, UP).await?;
    assert_eq!(catalog(&db.pool).await?, with);
    assert_eq!(state(&db.pool, kept).await?, available());
    Ok(())
}
