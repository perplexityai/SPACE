//! The schema that the `volume_mount_facts` migration adds, tested with the
//! migration's own two files: the node, the file system UUID, the two marks
//! and the command counter of `volumes`, the `volume_device_slots` table and
//! its keys, the plans of the reads by volume and by sandbox, and the guarded
//! down.
//!
//! Each test gets a database of its own that is migrated to the newest
//! version, so the migration is already applied there. A test that needs the
//! schema of before runs the down file, and one that needs the migration
//! applied again runs the up file, each in one transaction as the migrator
//! runs them.
//!
//! A later migration can add a `CHECK` of `volumes` that reads a column of
//! this one, or an index of `volumes` on one. The down of that migration runs
//! before this one's, so a test that runs this down to its end first removes
//! such a `CHECK` and such an index ([`drop_later`]).
//!
//! No verb of the store writes the new columns or a slot row yet, so the
//! tests write them with their own statements.

use std::time::{Duration, Instant};

use pplx_space_db_test_fixtures::plan::{PLAN_CACHE_MODES, explain_prepared};
use pplx_space_db_test_fixtures::{
    SEED_ORG_ID, SEED_USER_ID, pg_test_db, pg_test_db_with_max_connections,
};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

use crate::bind_state_schema_tests::{
    DEPENDENT_OBJECTS_STILL_EXIST, DUPLICATE_TABLE, FOREIGN_KEY_VIOLATION, LOCK_NOT_AVAILABLE,
    OBJECT_IN_USE, UNIQUE_VIOLATION, added, attached_volume, available, catalog, drop_later_checks,
    insert_sandboxes, migrate, new_volume, refusal, refused_by, set_state, state, volume_count,
};
use crate::in_use_tests::{new_sandbox, wait_until_blocked};

const UP: &str =
    include_str!("../../../../../db/postgres/20261223085327_volume_mount_facts.up.sql");
const DOWN: &str =
    include_str!("../../../../../db/postgres/20261223085327_volume_mount_facts.down.sql");

const SLOT_KEY: &str = "volume_device_slots_pkey";
const ONE_SLOT_KEY: &str = "volume_device_slots_volume_id_sandbox_id_key";
const BOUND_SANDBOX: &str = "volume_device_slots_volume_id_sandbox_id_fkey";

/// What the migration adds to a volume: the node, the file system UUID,
/// whether a node was asked, whether the file system is made, and the
/// command counter.
type Facts = (Option<Uuid>, Option<Uuid>, bool, bool, i64);

/// The facts of a volume that never had a mount.
const NONE: Facts = (None, None, false, false, 0);

async fn facts(pool: &PgPool, id: Uuid) -> TestResult<Facts> {
    Ok(sqlx::query_as(sql!(
        "SELECT node_id, filesystem_uuid, node_asked_at IS NOT NULL, formatted_at IS NOT NULL,
                command_counter
           FROM volumes
          WHERE id = $1"
    ))
    .bind(id)
    .fetch_one(pool)
    .await?)
}

async fn set_facts(pool: &PgPool, id: Uuid, facts: Facts) -> Result<(), sqlx::Error> {
    let (node, file_system, asked, formatted, counter) = facts;
    sqlx::query(sql!(
        "UPDATE volumes
            SET node_id = $2,
                filesystem_uuid = $3,
                node_asked_at = CASE WHEN $4 THEN now() END,
                formatted_at = CASE WHEN $5 THEN now() END,
                command_counter = $6
          WHERE id = $1"
    ))
    .bind(id)
    .bind(node)
    .bind(file_system)
    .bind(asked)
    .bind(formatted)
    .bind(counter)
    .execute(pool)
    .await
    .map(|_| ())
}

async fn insert_slot(
    pool: &PgPool,
    sandbox_id: Uuid,
    slot: i64,
    volume_id: Uuid,
) -> Result<(), sqlx::Error> {
    sqlx::query(sql!(
        "INSERT INTO volume_device_slots (sandbox_id, slot, volume_id) VALUES ($1, $2, $3)"
    ))
    .bind(sandbox_id)
    .bind(slot)
    .bind(volume_id)
    .execute(pool)
    .await
    .map(|_| ())
}

/// Every slot row as (sandbox, slot, volume), in the order of the key.
async fn slots(pool: &PgPool) -> TestResult<Vec<(Uuid, i64, Uuid)>> {
    Ok(sqlx::query_as(sql!(
        "SELECT sandbox_id, slot, volume_id FROM volume_device_slots ORDER BY sandbox_id, slot"
    ))
    .fetch_all(pool)
    .await?)
}

async fn delete_slots(pool: &PgPool) -> Result<(), sqlx::Error> {
    sqlx::query(sql!("DELETE FROM volume_device_slots"))
        .execute(pool)
        .await
        .map(|_| ())
}

/// Remove what a migration after this one added on its columns: every later
/// `CHECK` ([`drop_later_checks`]) and every index of `volumes` that has a
/// column of this migration in its key. A migration that adds such an index
/// removes it in its own down, which runs before this one's. Without that
/// order PostgreSQL drops the index with the column and says nothing.
async fn drop_later(pool: &PgPool) -> Result<(), sqlx::Error> {
    drop_later_checks(pool).await?;
    sqlx::query(sql!(
        "DO $$
         DECLARE
             later REGCLASS;
         BEGIN
             FOR later IN
                 SELECT i.indexrelid::REGCLASS
                   FROM pg_index i
                  WHERE i.indrelid = 'volumes'::REGCLASS
                    AND EXISTS (SELECT 1
                                  FROM pg_attribute a
                                 WHERE a.attrelid = i.indrelid
                                   AND a.attnum = ANY (i.indkey::INT2[])
                                   AND a.attname IN ('node_id', 'filesystem_uuid',
                                                     'node_asked_at', 'formatted_at',
                                                     'command_counter'))
             LOOP
                 EXECUTE format('DROP INDEX %s', later);
             END LOOP;
         END;
         $$"
    ))
    .execute(pool)
    .await
    .map(|_| ())
}

/// A volume that a release without the new columns inserts has no node, no
/// file system, neither mark and a counter of 0: the store's insert names
/// none of the columns.
#[tokio::test]
async fn a_new_volume_has_no_node_no_file_system_and_a_counter_of_zero() -> TestResult {
    let db = pg_test_db().await?;
    let id = new_volume(&db.pool).await?;
    assert_eq!(facts(&db.pool, id).await?, NONE);
    assert_eq!(slots(&db.pool).await?, []);
    Ok(())
}

/// A slot row belongs to the sandbox that its volume is bound to. A row for
/// another sandbox, for a volume that is bound to none, or for no volume is
/// refused and stores nothing. While a row exists the volume cannot be bound
/// to another sandbox, made available or deleted; once the row is gone it
/// can.
#[tokio::test]
async fn a_slot_row_belongs_to_the_sandbox_its_volume_is_bound_to() -> TestResult {
    let db = pg_test_db().await?;
    let sandbox = new_sandbox(&db.pool).await?;
    let other_sandbox = new_sandbox(&db.pool).await?;
    let bound = attached_volume(&db.pool, sandbox).await?;
    let free = new_volume(&db.pool).await?;

    let strangers = [
        (bound, other_sandbox),
        (free, sandbox),
        (Uuid::now_v7(), sandbox),
    ];
    for (volume_id, sandbox_id) in strangers {
        let error = insert_slot(&db.pool, sandbox_id, 0, volume_id)
            .await
            .expect_err("a slot row of a sandbox that the volume is not bound to");
        assert_eq!(
            refusal(&error),
            refused_by(BOUND_SANDBOX, FOREIGN_KEY_VIOLATION),
            "volume {volume_id} in sandbox {sandbox_id}"
        );
        assert_eq!(slots(&db.pool).await?, []);
    }

    insert_slot(&db.pool, sandbox, 0, bound).await?;
    let held = [(sandbox, 0, bound)];
    let attached = state(&db.pool, bound).await?;
    let moves = [
        (Some("attached"), Some(other_sandbox)),
        (Some("available"), None),
    ];
    for (word, sandbox_id) in moves {
        let error = set_state(&db.pool, bound, word, sandbox_id, None)
            .await
            .expect_err("a change of the bound sandbox under a slot row");
        assert_eq!(
            refusal(&error),
            refused_by(BOUND_SANDBOX, FOREIGN_KEY_VIOLATION),
            "to {sandbox_id:?}"
        );
        assert_eq!(state(&db.pool, bound).await?, attached, "to {sandbox_id:?}");
        assert_eq!(slots(&db.pool).await?, held);
    }
    let delete = sql!("DELETE FROM volumes WHERE id = $1");
    let error = sqlx::query(delete)
        .bind(bound)
        .execute(&db.pool)
        .await
        .expect_err("a delete of a volume that holds a slot");
    assert_eq!(
        refusal(&error),
        refused_by(BOUND_SANDBOX, FOREIGN_KEY_VIOLATION)
    );
    assert_eq!(volume_count(&db.pool).await?, 2);
    assert_eq!(slots(&db.pool).await?, held);

    delete_slots(&db.pool).await?;
    set_state(&db.pool, bound, Some("available"), None, None).await?;
    assert_eq!(state(&db.pool, bound).await?, available());
    let deleted = sqlx::query(delete).bind(bound).execute(&db.pool).await?;
    assert_eq!(deleted.rows_affected(), 1);
    assert_eq!(volume_count(&db.pool).await?, 1);
    Ok(())
}

/// A slot of a sandbox holds one volume, and a volume has one slot in its
/// sandbox. A second volume at a slot that is taken is refused by the
/// primary key; the insert that names that key as its conflict stores
/// nothing and is no error, and the same volume then gets the next slot. The
/// same slot number in two sandboxes is two rows.
#[tokio::test]
async fn a_slot_holds_one_volume_and_a_volume_has_one_slot() -> TestResult {
    let db = pg_test_db().await?;
    let sandbox = new_sandbox(&db.pool).await?;
    let other_sandbox = new_sandbox(&db.pool).await?;
    let first = attached_volume(&db.pool, sandbox).await?;
    let second = attached_volume(&db.pool, sandbox).await?;
    let elsewhere = attached_volume(&db.pool, other_sandbox).await?;
    insert_slot(&db.pool, sandbox, 0, first).await?;
    let one = [(sandbox, 0, first)];

    let error = insert_slot(&db.pool, sandbox, 0, second)
        .await
        .expect_err("a second volume at the slot");
    assert_eq!(refusal(&error), refused_by(SLOT_KEY, UNIQUE_VIOLATION));
    assert_eq!(slots(&db.pool).await?, one);

    let error = insert_slot(&db.pool, sandbox, 1, first)
        .await
        .expect_err("a second slot for the volume");
    assert_eq!(refusal(&error), refused_by(ONE_SLOT_KEY, UNIQUE_VIOLATION));
    assert_eq!(slots(&db.pool).await?, one);

    let take = sql!(
        "INSERT INTO volume_device_slots (sandbox_id, slot, volume_id) VALUES ($1, $2, $3)
         ON CONFLICT ON CONSTRAINT volume_device_slots_pkey DO NOTHING"
    );
    let mut taken = Vec::new();
    for slot in 0..2_i64 {
        let stored = sqlx::query(take)
            .bind(sandbox)
            .bind(slot)
            .bind(second)
            .execute(&db.pool)
            .await?;
        taken.push(stored.rows_affected());
    }
    assert_eq!(taken, [0, 1]);

    insert_slot(&db.pool, other_sandbox, 0, elsewhere).await?;
    let mut all = vec![
        (sandbox, 0, first),
        (sandbox, 1, second),
        (other_sandbox, 0, elsewhere),
    ];
    all.sort();
    assert_eq!(slots(&db.pool).await?, all);
    Ok(())
}

/// The slot of one volume and the slots of one sandbox are each read through
/// an index, with a custom and with a generic plan: among 400 slot rows the
/// read handles the one row it returns, not the table.
#[tokio::test]
async fn the_slot_of_a_volume_and_the_slots_of_a_sandbox_are_read_by_index() -> TestResult {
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
        "INSERT INTO volume_device_slots (sandbox_id, slot, volume_id)
         SELECT v.bound_sandbox_id, 0, v.id FROM volumes v"
    ))
    .execute(&db.pool)
    .await?;
    sqlx::query(sql!("ANALYZE volumes, volume_device_slots"))
        .execute(&db.pool)
        .await?;
    assert_eq!(slots(&db.pool).await?.len(), 400);

    let reads = [
        (
            "volume_id",
            "00000000-0000-7000-8000-0000000000c8",
            ONE_SLOT_KEY,
        ),
        (
            "sandbox_id",
            "00000000-0000-7000-9000-0000000000c8",
            SLOT_KEY,
        ),
    ];
    for (column, id, index) in reads {
        let prepare = format!(
            "PREPARE plan_under_test(uuid) AS
             SELECT sandbox_id, slot, volume_id, created_at
               FROM volume_device_slots WHERE {column} = $1"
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

/// What the migration adds is exactly five columns of `volumes` and the
/// `volume_device_slots` table with its two indexes and three constraints,
/// none of them a `CHECK`. The down removes exactly that and keeps the
/// volumes; the up brings the same catalog back, and every volume that was
/// there has no node, no file system and a counter of 0.
#[tokio::test]
async fn the_down_and_the_up_change_only_the_mount_facts_and_the_slots() -> TestResult {
    let db = pg_test_db().await?;
    drop_later(&db.pool).await?;
    let kept = new_volume(&db.pool).await?;
    let with = catalog(&db.pool).await?;

    migrate(&db.pool, DOWN).await?;
    let without = catalog(&db.pool).await?;
    let [relations, columns, constraints] =
        [0, 1, 2].map(|part| added(&with[part], &without[part]));
    assert_eq!(
        relations,
        [
            "volume_device_slots r",
            "volume_device_slots_pkey i",
            "volume_device_slots_volume_id_sandbox_id_key i",
        ]
    );
    assert_eq!(
        columns,
        [
            "volume_device_slots.created_at timestamp with time zone NO now()",
            "volume_device_slots.sandbox_id uuid NO -",
            "volume_device_slots.slot bigint NO -",
            "volume_device_slots.volume_id uuid NO -",
            "volumes.command_counter bigint NO 0",
            "volumes.filesystem_uuid uuid YES -",
            "volumes.formatted_at timestamp with time zone YES -",
            "volumes.node_asked_at timestamp with time zone YES -",
            "volumes.node_id uuid YES -",
        ]
    );
    assert_eq!(
        constraints,
        [
            "volume_device_slots.volume_device_slots_pkey PRIMARY KEY (sandbox_id, slot)",
            "volume_device_slots.volume_device_slots_volume_id_sandbox_id_fkey FOREIGN KEY \
             (volume_id, sandbox_id) REFERENCES volumes(id, bound_sandbox_id)",
            "volume_device_slots.volume_device_slots_volume_id_sandbox_id_key UNIQUE (volume_id, \
             sandbox_id)",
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
    assert_eq!(state(&db.pool, kept).await?, available());

    migrate(&db.pool, UP).await?;
    assert_eq!(catalog(&db.pool).await?, with);
    assert_eq!(facts(&db.pool, kept).await?, NONE);
    Ok(())
}

/// The down refuses, with `object_in_use`, while one volume has a node, a
/// file system, one of the two marks or a started operation, or one slot is
/// held, and it says how many there are. It refuses before it takes a lock:
/// another session holds one here that the down's LOCK TABLE would wait for.
/// A refused down leaves the columns, the table and the rows. Once no volume
/// has any of the six the down runs.
#[tokio::test]
async fn the_down_refuses_while_a_volume_has_a_node_a_file_system_an_operation_or_a_slot()
-> TestResult {
    const ONE_VOLUME: &str = "while 1 volume(s) have a node, a file system or a started operation \
                              and 0 slot(s) are held";
    const ONE_SLOT: &str = "while 0 volume(s) have a node, a file system or a started operation \
                            and 1 slot(s) are held";
    let db = pg_test_db_with_max_connections(4).await?;
    drop_later(&db.pool).await?;
    let id = new_volume(&db.pool).await?;
    let sandbox = new_sandbox(&db.pool).await?;
    let other = new_sandbox(&db.pool).await?;
    let with = catalog(&db.pool).await?;

    let cases: [(&str, Option<Facts>); 6] = [
        ("node", Some((Some(other), None, false, false, 0))),
        ("file system", Some((None, Some(other), false, false, 0))),
        ("node asked", Some((None, None, true, false, 0))),
        ("formatted", Some((None, None, false, true, 0))),
        ("counter", Some((None, None, false, false, 1))),
        ("slot", None),
    ];
    for (case, one_fact) in cases {
        let count = if let Some(one_fact) = one_fact {
            set_facts(&db.pool, id, one_fact).await?;
            ONE_VOLUME
        } else {
            set_state(&db.pool, id, Some("attached"), Some(sandbox), None).await?;
            insert_slot(&db.pool, sandbox, 0, id).await?;
            ONE_SLOT
        };
        let before = (
            facts(&db.pool, id).await?,
            state(&db.pool, id).await?,
            slots(&db.pool).await?,
        );

        let mut reader = db.pool.begin().await?;
        sqlx::query(sql!("LOCK TABLE volumes IN ACCESS SHARE MODE"))
            .execute(&mut *reader)
            .await?;
        let error = migrate(&db.pool, DOWN).await.expect_err(case);
        reader.rollback().await?;
        assert_eq!(refusal(&error).0, OBJECT_IN_USE, "{case}: {error}");
        assert!(error.to_string().contains(count), "{case}: {error}");
        let after = (
            facts(&db.pool, id).await?,
            state(&db.pool, id).await?,
            slots(&db.pool).await?,
        );
        assert_eq!(after, before, "{case}");
        assert_eq!(catalog(&db.pool).await?, with, "{case}");

        delete_slots(&db.pool).await?;
        set_state(&db.pool, id, Some("available"), None, None).await?;
        set_facts(&db.pool, id, NONE).await?;
    }

    migrate(&db.pool, DOWN).await?;
    let table: Option<String> =
        sqlx::query_scalar(sql!("SELECT to_regclass('volume_device_slots')::text"))
            .fetch_one(&db.pool)
            .await?;
    assert_eq!(table, None);
    assert_eq!(volume_count(&db.pool).await?, 1);
    Ok(())
}

/// An operation that starts on a volume while the down waits for its table
/// lock is still refused: the down checks again under the lock. The writer
/// here has changed the row but not committed when the down makes its first
/// check, and commits once the down waits.
#[tokio::test]
async fn the_down_refuses_an_operation_started_while_it_waited_for_its_lock() -> TestResult {
    let db = pg_test_db_with_max_connections(4).await?;
    let id = new_volume(&db.pool).await?;
    let with = catalog(&db.pool).await?;
    let mut writer = db.pool.begin().await?;
    sqlx::query(sql!(
        "UPDATE volumes SET command_counter = command_counter + 1 WHERE id = $1"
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

    let error = down.expect_err("the down ran over a volume with a started operation");
    assert_eq!(refusal(&error).0, OBJECT_IN_USE, "{error}");
    assert!(
        error
            .to_string()
            .contains("while 1 volume(s) have a node, a file system or a started operation"),
        "{error}"
    );
    assert_eq!(facts(&db.pool, id).await?, (None, None, false, false, 1));
    assert_eq!(catalog(&db.pool).await?, with);
    Ok(())
}

/// The down and the up each wait one second for a lock and then fail with
/// `lock_not_available`, and a failed one changes nothing. A reader's lock on
/// `volumes` is enough to make both wait.
#[tokio::test]
async fn the_down_and_the_up_of_the_slots_give_up_on_a_lock_after_one_second() -> TestResult {
    let db = pg_test_db_with_max_connections(4).await?;
    drop_later(&db.pool).await?;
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
/// The down that fails after it dropped `volume_device_slots`, and the up
/// that fails after it added the five columns, leave the catalog and the
/// volumes as they were.
///
/// The down fails here because a view, as a later migration could add it,
/// reads the command counter; it runs once the view is gone. The up fails
/// because a table with the name `volume_device_slots` exists.
#[tokio::test]
async fn a_down_or_an_up_of_the_slots_that_fails_between_two_statements_changes_nothing()
-> TestResult {
    let db = pg_test_db().await?;
    drop_later(&db.pool).await?;
    let kept = new_volume(&db.pool).await?;
    let with = catalog(&db.pool).await?;

    sqlx::query(sql!(
        "CREATE VIEW later_volume_counters AS SELECT id, command_counter FROM volumes"
    ))
    .execute(&db.pool)
    .await?;
    let with_later = catalog(&db.pool).await?;
    let error = migrate(&db.pool, DOWN)
        .await
        .expect_err("the down ran under a view that reads the counter");
    assert_eq!(refusal(&error).0, DEPENDENT_OBJECTS_STILL_EXIST, "{error}");
    assert_eq!(catalog(&db.pool).await?, with_later);
    assert_eq!(facts(&db.pool, kept).await?, NONE);
    assert_eq!(slots(&db.pool).await?, []);

    sqlx::query(sql!("DROP VIEW later_volume_counters"))
        .execute(&db.pool)
        .await?;
    assert_eq!(catalog(&db.pool).await?, with);
    migrate(&db.pool, DOWN).await?;

    sqlx::query(sql!("CREATE TABLE volume_device_slots (id UUID)"))
        .execute(&db.pool)
        .await?;
    let without = catalog(&db.pool).await?;
    let error = migrate(&db.pool, UP)
        .await
        .expect_err("the up ran over a table with the name of its own");
    assert_eq!(refusal(&error).0, DUPLICATE_TABLE, "{error}");
    assert_eq!(catalog(&db.pool).await?, without);
    assert_eq!(volume_count(&db.pool).await?, 1);

    sqlx::query(sql!("DROP TABLE volume_device_slots"))
        .execute(&db.pool)
        .await?;
    migrate(&db.pool, UP).await?;
    assert_eq!(catalog(&db.pool).await?, with);
    assert_eq!(facts(&db.pool, kept).await?, NONE);
    Ok(())
}
