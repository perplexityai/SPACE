//! The schema that the `volumes_bound_sandbox_index`, the
//! `volumes_bound_sandbox_key` and the `volumes_bound_sandbox_key_validate`
//! migrations add, tested with their own six files: the foreign key from
//! the bound sandbox of a volume to the row of the sandbox, with no action
//! on a delete and validated, and the index that its check reads.
//!
//! Each test gets a database of its own that is migrated to the newest
//! version, so the three migrations are already applied there. A test that
//! needs the schema of before runs the down files, and one that needs a
//! migration applied again runs its up file, each as the migrator runs it: a
//! file of the key or of its validation in one transaction, a file of the
//! index as one statement in no transaction.
//!
//! The tests write the columns with their own statements.

use std::time::{Duration, Instant};

use pplx_space_db_test_fixtures::plan::{PLAN_CACHE_MODES, explain_prepared};
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, pg_test_db_with_max_connections};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

use crate::bind_state_schema_tests::{
    FOREIGN_KEY_VIOLATION, LOCK_NOT_AVAILABLE, added, available, catalog, insert_sandboxes,
    migrate, new_volume, refusal, refused_by, set_state, state, volume_count,
};
use crate::in_use_tests::{new_sandbox, wait_until_blocked};

const INDEX_UP: &str =
    include_str!("../../../../../db/postgres/20261223085329_volumes_bound_sandbox_index.up.sql");
const INDEX_DOWN: &str =
    include_str!("../../../../../db/postgres/20261223085329_volumes_bound_sandbox_index.down.sql");
const KEY_UP: &str =
    include_str!("../../../../../db/postgres/20261223085331_volumes_bound_sandbox_key.up.sql");
const KEY_DOWN: &str =
    include_str!("../../../../../db/postgres/20261223085331_volumes_bound_sandbox_key.down.sql");
const VALIDATE_UP: &str = include_str!(
    "../../../../../db/postgres/20261223085332_volumes_bound_sandbox_key_validate.up.sql"
);
const VALIDATE_DOWN: &str = include_str!(
    "../../../../../db/postgres/20261223085332_volumes_bound_sandbox_key_validate.down.sql"
);

const KEY: &str = "volumes_bound_sandbox_id_fkey";
const INDEX: &str = "volumes_bound_sandbox_id_idx";
const UNDEFINED_OBJECT: &str = "42704";
const DUPLICATE_OBJECT: &str = "42710";
const DUPLICATE_TABLE: &str = "42P07";

/// The words of a volume in use, each with the failure reason that the
/// schema asks of it; the last is a word that only a later release knows.
const IN_USE: [(&str, Option<&str>); 4] = [
    ("attaching", None),
    ("attached", None),
    ("failed_bound", Some("mount_failed")),
    ("detaching", None),
];

/// Run a file of the index as the migrator does: its one statement, in no
/// transaction. PostgreSQL refuses the statement in a transaction, and a
/// file of two statements is one.
async fn migrate_alone(pool: &PgPool, file: &'static str) -> Result<(), sqlx::Error> {
    sqlx::raw_sql(sqlx::AssertSqlSafe(file))
        .execute(pool)
        .await
        .map(|_| ())
}

async fn delete_sandbox(pool: &PgPool, id: Uuid) -> Result<u64, sqlx::Error> {
    sqlx::query(sql!("DELETE FROM sandboxes WHERE id = $1"))
        .bind(id)
        .execute(pool)
        .await
        .map(|done| done.rows_affected())
}

/// The line of the key in the catalog, validated or not.
fn key_line(validated: bool) -> String {
    let not_valid = if validated { "" } else { " NOT VALID" };
    format!("volumes.{KEY} FOREIGN KEY (bound_sandbox_id) REFERENCES sandboxes(id){not_valid}")
}

/// Whether sandbox `id` has its row.
async fn has_row(pool: &PgPool, id: Uuid) -> TestResult<bool> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT EXISTS (SELECT 1 FROM sandboxes WHERE id = $1)"
    ))
    .bind(id)
    .fetch_one(pool)
    .await?)
}

/// A volume is bound only to a sandbox that has its row: a write that binds
/// a volume to an id with no row, from available or from another sandbox, is
/// refused by the key and leaves the row as it was.
#[tokio::test]
async fn a_volume_is_bound_only_to_a_sandbox_that_has_its_row() -> TestResult {
    let db = pg_test_db_with_max_connections(4).await?;
    let id = new_volume(&db.pool).await?;
    let sandbox = new_sandbox(&db.pool).await?;

    for (word, reason) in IN_USE {
        let error = set_state(&db.pool, id, Some(word), Some(Uuid::now_v7()), reason)
            .await
            .expect_err("a volume was bound to a sandbox with no row");
        assert_eq!(
            refusal(&error),
            refused_by(KEY, FOREIGN_KEY_VIOLATION),
            "{word}"
        );
        assert_eq!(state(&db.pool, id).await?, available(), "{word}");
    }

    set_state(&db.pool, id, Some("attaching"), Some(sandbox), None).await?;
    let bound = state(&db.pool, id).await?;
    assert_eq!(bound.1, Some(sandbox));
    let error = set_state(&db.pool, id, Some("attaching"), Some(Uuid::now_v7()), None)
        .await
        .expect_err("a bound volume was moved to a sandbox with no row");
    assert_eq!(refusal(&error), refused_by(KEY, FOREIGN_KEY_VIOLATION));
    assert_eq!(state(&db.pool, id).await?, bound);
    Ok(())
}

/// While a volume is bound to a sandbox, in any state, a delete of the row
/// of the sandbox is refused by the key, and the sandbox and the volume stay
/// as they were. Once the volume is available again the same delete removes
/// the sandbox and leaves the volume.
async fn the_delete_of_a_bound_sandbox_is_refused(pool: &PgPool) -> TestResult {
    for (word, reason) in IN_USE {
        let id = new_volume(pool).await?;
        let sandbox = new_sandbox(pool).await?;
        set_state(pool, id, Some(word), Some(sandbox), reason).await?;
        let bound = state(pool, id).await?;
        let volumes = volume_count(pool).await?;

        let error = delete_sandbox(pool, sandbox)
            .await
            .expect_err("a sandbox was removed under a bound volume");
        assert_eq!(
            refusal(&error),
            refused_by(KEY, FOREIGN_KEY_VIOLATION),
            "{word}"
        );
        assert!(has_row(pool, sandbox).await?, "{word}");
        assert_eq!(state(pool, id).await?, bound, "{word}");

        set_state(pool, id, Some("available"), None, None).await?;
        assert_eq!(delete_sandbox(pool, sandbox).await?, 1, "{word}");
        assert!(!has_row(pool, sandbox).await?, "{word}");
        assert_eq!(state(pool, id).await?, available(), "{word}");
        assert_eq!(volume_count(pool).await?, volumes, "{word}");
    }
    Ok(())
}

/// The key has no action on a delete: a sandbox row is not removed while a
/// volume is bound to it.
#[tokio::test]
async fn a_sandbox_row_is_not_removed_while_a_volume_is_bound_to_it() -> TestResult {
    let db = pg_test_db_with_max_connections(4).await?;
    the_delete_of_a_bound_sandbox_is_refused(&db.pool).await
}

/// The key holds for a delete before it is validated: on the catalog that
/// the migration of the key leaves, before the migration that validates it
/// runs, a sandbox row is not removed while a volume is bound to it.
#[tokio::test]
async fn a_sandbox_row_is_not_removed_while_the_key_is_not_validated() -> TestResult {
    let db = pg_test_db_with_max_connections(4).await?;
    let with = catalog(&db.pool).await?;
    migrate(&db.pool, VALIDATE_DOWN).await?;
    migrate(&db.pool, KEY_DOWN).await?;
    migrate(&db.pool, KEY_UP).await?;
    let not_validated = catalog(&db.pool).await?;
    assert_eq!(added(&with[2], &not_validated[2]), [key_line(true)]);
    assert_eq!(added(&not_validated[2], &with[2]), [key_line(false)]);

    the_delete_of_a_bound_sandbox_is_refused(&db.pool).await?;
    assert_eq!(catalog(&db.pool).await?, not_validated);
    Ok(())
}

/// A delete of a sandbox row that runs while a write binds a volume to the
/// sandbox waits for that write. When the write commits, the delete is
/// refused and removes nothing; when the write rolls back, the delete
/// removes the sandbox.
#[tokio::test]
async fn a_sandbox_delete_waits_for_a_bind_that_has_not_committed() -> TestResult {
    let db = pg_test_db_with_max_connections(4).await?;
    for commit in [true, false] {
        let id = new_volume(&db.pool).await?;
        let sandbox = new_sandbox(&db.pool).await?;
        let mut binder = db.pool.begin().await?;
        sqlx::query(sql!(
            "UPDATE volumes SET bind_state = 'attaching', bound_sandbox_id = $2 WHERE id = $1"
        ))
        .bind(id)
        .bind(sandbox)
        .execute(&mut *binder)
        .await?;

        let pool = db.pool.clone();
        let delete = tokio::spawn(async move { delete_sandbox(&pool, sandbox).await });
        let seen = wait_until_blocked(&mut *binder, || delete.is_finished()).await;
        // The binder ends before any assert, so a failure leaves no blocked task.
        if commit {
            binder.commit().await?;
        } else {
            binder.rollback().await?;
        }
        let delete = delete.await?;
        assert_eq!(seen, Ok(()), "the delete did not wait for the bind");

        if commit {
            let error = delete.expect_err("a sandbox was removed under a bound volume");
            assert_eq!(refusal(&error), refused_by(KEY, FOREIGN_KEY_VIOLATION));
            assert!(has_row(&db.pool, sandbox).await?);
            assert_eq!(state(&db.pool, id).await?.1, Some(sandbox));
        } else {
            assert_eq!(delete?, 1);
            assert!(!has_row(&db.pool, sandbox).await?);
            assert_eq!(state(&db.pool, id).await?, available());
        }
    }
    Ok(())
}

/// A write that binds a volume to a sandbox while a delete of the row of the
/// sandbox has not committed waits for that delete. When the delete commits,
/// the write is refused and the volume stays available; when the delete
/// rolls back, the write binds the volume.
#[tokio::test]
async fn a_bind_waits_for_a_sandbox_delete_that_has_not_committed() -> TestResult {
    let db = pg_test_db_with_max_connections(4).await?;
    for commit in [true, false] {
        let id = new_volume(&db.pool).await?;
        let sandbox = new_sandbox(&db.pool).await?;
        let mut deleter = db.pool.begin().await?;
        sqlx::query(sql!("DELETE FROM sandboxes WHERE id = $1"))
            .bind(sandbox)
            .execute(&mut *deleter)
            .await?;

        let pool = db.pool.clone();
        let bind = tokio::spawn(async move {
            set_state(&pool, id, Some("attaching"), Some(sandbox), None).await
        });
        let seen = wait_until_blocked(&mut *deleter, || bind.is_finished()).await;
        // The deleter ends before any assert, so a failure leaves no blocked task.
        if commit {
            deleter.commit().await?;
        } else {
            deleter.rollback().await?;
        }
        let bind = bind.await?;
        assert_eq!(seen, Ok(()), "the bind did not wait for the delete");

        if commit {
            let error = bind.expect_err("a volume was bound to a removed sandbox");
            assert_eq!(refusal(&error), refused_by(KEY, FOREIGN_KEY_VIOLATION));
            assert_eq!(state(&db.pool, id).await?, available());
            assert!(!has_row(&db.pool, sandbox).await?);
        } else {
            bind?;
            assert_eq!(state(&db.pool, id).await?.1, Some(sandbox));
            assert!(has_row(&db.pool, sandbox).await?);
        }
    }
    Ok(())
}

/// The volumes of one sandbox are read through the index, with a custom and
/// with a generic plan: among 400 bound volumes the read handles the one row
/// it returns, not the table. The check of the key on a delete of a sandbox
/// row is a read of this form.
#[tokio::test]
async fn the_volumes_of_a_sandbox_are_read_by_index() -> TestResult {
    const ROWS: i64 = 400;
    let db = pg_test_db_with_max_connections(4).await?;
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
    sqlx::query(sql!("ANALYZE volumes"))
        .execute(&db.pool)
        .await?;
    assert_eq!(volume_count(&db.pool).await?, ROWS);

    let prepare = "PREPARE plan_under_test(uuid) AS
                   SELECT id FROM volumes WHERE bound_sandbox_id = $1";
    let execute = "EXECUTE plan_under_test('00000000-0000-7000-9000-0000000000c8')";
    for plan_cache_mode in PLAN_CACHE_MODES {
        let plan = explain_prepared(&db.pool, prepare, execute, plan_cache_mode).await?;
        let outline = plan.outline();
        let handled = plan.rows_handled();
        // A plan whose rows didn't parse would pass any upper bound.
        assert!(handled >= 1.0, "({plan_cache_mode}):{outline}");
        assert!(handled <= 2.0, "({plan_cache_mode}):{outline}");
        assert!(
            outline.contains(&format!("using {INDEX}")),
            "({plan_cache_mode}):{outline}"
        );
    }
    Ok(())
}

/// Run the three downs and then the three ups, in the order of the
/// migrator, on a database whose catalog is `with`. Each down removes what
/// its up added and nothing else: the down of the validation leaves the key
/// not validated, the down of the key removes the key, the down of the index
/// removes the index. The three ups bring the same catalog back.
async fn run_the_downs_and_the_ups(pool: &PgPool, with: &[Vec<String>; 3]) -> TestResult {
    let none = Vec::<String>::new();

    migrate(pool, VALIDATE_DOWN).await?;
    let not_validated = catalog(pool).await?;
    assert_eq!(not_validated[0], with[0]);
    assert_eq!(not_validated[1], with[1]);
    assert_eq!(added(&with[2], &not_validated[2]), [key_line(true)]);
    assert_eq!(added(&not_validated[2], &with[2]), [key_line(false)]);

    migrate(pool, KEY_DOWN).await?;
    let without_key = catalog(pool).await?;
    let [relations, columns, constraints] =
        [0, 1, 2].map(|part| added(&not_validated[part], &without_key[part]));
    assert_eq!(relations, none);
    assert_eq!(columns, none);
    assert_eq!(constraints, [key_line(false)]);

    migrate_alone(pool, INDEX_DOWN).await?;
    let without = catalog(pool).await?;
    let [relations, columns, constraints] =
        [0, 1, 2].map(|part| added(&without_key[part], &without[part]));
    assert_eq!(relations, [format!("{INDEX} i")]);
    assert_eq!(columns, none);
    assert_eq!(constraints, none);
    // The downs removed nothing else: all that they left was there before.
    for (part, removed) in [(0, 1), (1, 0), (2, 1)] {
        assert_eq!(added(&without[part], &with[part]), none);
        assert_eq!(without[part].len() + removed, with[part].len());
    }

    migrate_alone(pool, INDEX_UP).await?;
    assert_eq!(catalog(pool).await?, without_key);
    migrate(pool, KEY_UP).await?;
    assert_eq!(catalog(pool).await?, not_validated);
    migrate(pool, VALIDATE_UP).await?;
    assert_eq!(&catalog(pool).await?, with);
    Ok(())
}

/// What the three migrations add is exactly one foreign key of `volumes`,
/// with no action on a delete and validated, and one index, on the bound
/// sandbox alone and valid. The downs and the ups run on a table with no
/// volume and on one with volumes, a free one and a bound one, and keep
/// every volume and its sandbox as they were.
#[tokio::test]
async fn the_downs_and_the_ups_change_only_the_key_and_the_index() -> TestResult {
    let db = pg_test_db_with_max_connections(4).await?;
    let with = catalog(&db.pool).await?;
    assert_eq!(
        with[2]
            .iter()
            .filter(|line| line.contains(KEY))
            .collect::<Vec<_>>(),
        [&key_line(true)]
    );
    let index: (String, bool) = sqlx::query_as(sql!(
        "SELECT pg_get_indexdef(indexrelid), indisvalid FROM pg_index
          WHERE indexrelid = 'volumes_bound_sandbox_id_idx'::REGCLASS"
    ))
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(
        index,
        (
            format!("CREATE INDEX {INDEX} ON public.volumes USING btree (bound_sandbox_id)"),
            true
        )
    );

    assert_eq!(volume_count(&db.pool).await?, 0);
    run_the_downs_and_the_ups(&db.pool, &with).await?;
    assert_eq!(volume_count(&db.pool).await?, 0);

    let free = new_volume(&db.pool).await?;
    let bound = new_volume(&db.pool).await?;
    let sandbox = new_sandbox(&db.pool).await?;
    set_state(&db.pool, bound, Some("attached"), Some(sandbox), None).await?;
    let bound_before = state(&db.pool, bound).await?;
    run_the_downs_and_the_ups(&db.pool, &with).await?;
    assert_eq!(volume_count(&db.pool).await?, 2);
    assert!(has_row(&db.pool, sandbox).await?);
    assert_eq!(state(&db.pool, free).await?, available());
    assert_eq!(state(&db.pool, bound).await?, bound_before);
    assert_eq!(bound_before.1, Some(sandbox));
    Ok(())
}

/// The key is added over a volume that is bound to a sandbox with no row:
/// it is added not validated and reads no volume. The validation then fails
/// on that volume with a foreign key violation, changes nothing and leaves
/// the key not validated, so a key that reads `NOT VALID` is a migration
/// that did not finish. Once the volume is free the same file validates the
/// key.
#[tokio::test]
async fn the_validation_fails_while_a_volume_is_bound_to_a_sandbox_with_no_row() -> TestResult {
    let db = pg_test_db_with_max_connections(4).await?;
    let with = catalog(&db.pool).await?;
    let id = new_volume(&db.pool).await?;
    migrate(&db.pool, VALIDATE_DOWN).await?;
    migrate(&db.pool, KEY_DOWN).await?;
    set_state(&db.pool, id, Some("attached"), Some(Uuid::now_v7()), None).await?;
    let bound = state(&db.pool, id).await?;

    migrate(&db.pool, KEY_UP).await?;
    let not_validated = catalog(&db.pool).await?;
    assert_eq!(added(&not_validated[2], &with[2]), [key_line(false)]);

    let error = migrate(&db.pool, VALIDATE_UP)
        .await
        .expect_err("the key was validated over a volume of a sandbox with no row");
    assert_eq!(refusal(&error), refused_by(KEY, FOREIGN_KEY_VIOLATION));
    assert_eq!(catalog(&db.pool).await?, not_validated);
    assert_eq!(state(&db.pool, id).await?, bound);

    set_state(&db.pool, id, Some("available"), None, None).await?;
    migrate(&db.pool, VALIDATE_UP).await?;
    assert_eq!(catalog(&db.pool).await?, with);
    assert_eq!(state(&db.pool, id).await?, available());
    Ok(())
}

/// What one file of the key or of its validation waits for.
struct Waits {
    name: &'static str,
    file: &'static str,
    /// A lock on `sandboxes` that the first lock of the file waits for.
    sandboxes: &'static str,
    /// A lock on `volumes` that the second lock of the file is refused by.
    volumes: &'static str,
    /// Statements of an open transaction beside which the file runs.
    beside: &'static [&'static str],
}

const ROW_WRITES: &str = "ROW EXCLUSIVE";

/// The files in an order in which each one finds what it changes: the two
/// downs, then the two ups. The up of the key runs under the lock that a
/// write of a row that references a sandbox holds on `sandboxes`. The up of
/// the validation waits only for a lock that stops every query of
/// `sandboxes`, is refused by a vacuum of `volumes`, and runs beside a
/// transaction that has written a row of each table and has not committed.
const FILES: [Waits; 4] = [
    Waits {
        name: "the down of the validation",
        file: VALIDATE_DOWN,
        sandboxes: ROW_WRITES,
        volumes: ROW_WRITES,
        beside: &[],
    },
    Waits {
        name: "the down of the key",
        file: KEY_DOWN,
        sandboxes: ROW_WRITES,
        volumes: ROW_WRITES,
        beside: &[],
    },
    Waits {
        name: "the up of the key",
        file: KEY_UP,
        sandboxes: ROW_WRITES,
        volumes: ROW_WRITES,
        beside: &["LOCK TABLE sandboxes IN ROW SHARE MODE"],
    },
    Waits {
        name: "the up of the validation",
        file: VALIDATE_UP,
        sandboxes: "ACCESS EXCLUSIVE",
        volumes: "SHARE UPDATE EXCLUSIVE",
        beside: &[
            "UPDATE sandboxes SET lifecycle = lifecycle",
            "UPDATE volumes SET limit_mib = limit_mib",
        ],
    },
];

/// Open a transaction and run `statements` in it.
async fn hold(
    pool: &PgPool,
    statements: &[String],
) -> Result<sqlx::Transaction<'static, sqlx::Postgres>, sqlx::Error> {
    let mut holder = pool.begin().await?;
    for statement in statements {
        sqlx::raw_sql(sqlx::AssertSqlSafe(statement.clone()))
            .execute(&mut *holder)
            .await?;
    }
    Ok(holder)
}

/// A file of the key or of its validation waits only for its first lock,
/// the one on `sandboxes`: under a lock there that it conflicts with it
/// fails with `lock_not_available` after its lock timeout of 200 ms. Under
/// such a lock on `volumes` it does not wait: it fails with
/// `lock_not_available` because the lock is not free. A failed file changes
/// nothing. Each up runs beside the locks and the writes that [`FILES`]
/// names for it.
#[tokio::test]
async fn a_file_of_the_key_waits_only_for_sandboxes_and_not_for_volumes() -> TestResult {
    let db = pg_test_db_with_max_connections(4).await?;
    let id = new_volume(&db.pool).await?;
    let sandbox = new_sandbox(&db.pool).await?;
    set_state(&db.pool, id, Some("attached"), Some(sandbox), None).await?;
    let with = catalog(&db.pool).await?;
    for Waits {
        name,
        file,
        sandboxes,
        volumes,
        beside,
    } in FILES
    {
        let before = catalog(&db.pool).await?;

        let lock = format!("LOCK TABLE sandboxes IN {sandboxes} MODE");
        let holder = hold(&db.pool, &[lock]).await?;
        let started = Instant::now();
        let error = migrate(&db.pool, file).await.expect_err(name);
        let waited = started.elapsed();
        holder.rollback().await?;
        assert_eq!(refusal(&error).0, LOCK_NOT_AVAILABLE, "{name}: {error}");
        assert!(
            error.to_string().contains("lock timeout"),
            "{name}: {error}"
        );
        assert!(waited >= Duration::from_millis(180), "{name}: {waited:?}");
        assert!(waited < Duration::from_secs(4), "{name}: {waited:?}");
        assert_eq!(catalog(&db.pool).await?, before, "{name}");

        let lock = format!("LOCK TABLE volumes IN {volumes} MODE");
        let holder = hold(&db.pool, &[lock]).await?;
        let error = migrate(&db.pool, file).await.expect_err(name);
        holder.rollback().await?;
        assert_eq!(refusal(&error).0, LOCK_NOT_AVAILABLE, "{name}: {error}");
        assert!(
            error
                .to_string()
                .contains("could not obtain lock on relation \"volumes\""),
            "{name}: {error}"
        );
        assert_eq!(catalog(&db.pool).await?, before, "{name}");

        let statements: Vec<String> = beside.iter().map(|&text| text.to_owned()).collect();
        let holder = hold(&db.pool, &statements).await?;
        let ran = migrate(&db.pool, file).await;
        holder.rollback().await?;
        ran?;
        assert_ne!(catalog(&db.pool).await?, before, "{name}");
    }
    assert_eq!(catalog(&db.pool).await?, with);
    assert_eq!(state(&db.pool, id).await?.1, Some(sandbox));
    Ok(())
}

/// A file that runs a second time changes nothing. The up of the key finds
/// its key and fails, and the up of the index finds its index and fails: it
/// does not skip an index that a failed build left. Each file of the
/// validation runs again over what it left. With no key, the down of the
/// key and both files of the validation fail; the down of the index runs
/// again over no index.
#[tokio::test]
async fn a_file_that_runs_a_second_time_changes_nothing() -> TestResult {
    let db = pg_test_db_with_max_connections(4).await?;
    let with = catalog(&db.pool).await?;

    migrate(&db.pool, VALIDATE_UP).await?;
    let error = migrate(&db.pool, KEY_UP)
        .await
        .expect_err("the up of the key ran over its key");
    assert_eq!(refusal(&error).0, DUPLICATE_OBJECT, "{error}");
    let error = migrate_alone(&db.pool, INDEX_UP)
        .await
        .expect_err("the up of the index ran over its index");
    assert_eq!(refusal(&error).0, DUPLICATE_TABLE, "{error}");
    assert_eq!(catalog(&db.pool).await?, with);

    migrate(&db.pool, VALIDATE_DOWN).await?;
    let not_validated = catalog(&db.pool).await?;
    assert_ne!(not_validated, with);
    migrate(&db.pool, VALIDATE_DOWN).await?;
    assert_eq!(catalog(&db.pool).await?, not_validated);

    migrate(&db.pool, KEY_DOWN).await?;
    migrate_alone(&db.pool, INDEX_DOWN).await?;
    let without = catalog(&db.pool).await?;
    for (file, name) in [
        (KEY_DOWN, "the down of the key"),
        (VALIDATE_UP, "the up of the validation"),
        (VALIDATE_DOWN, "the down of the validation"),
    ] {
        let error = migrate(&db.pool, file).await.expect_err(name);
        assert_eq!(refusal(&error).0, UNDEFINED_OBJECT, "{name}: {error}");
    }
    migrate_alone(&db.pool, INDEX_DOWN).await?;
    assert_eq!(catalog(&db.pool).await?, without);
    Ok(())
}
