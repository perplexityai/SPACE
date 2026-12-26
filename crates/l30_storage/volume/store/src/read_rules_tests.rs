//! What the reads take from the attachment and mount tables: which volume is
//! in use, which is tied to a sandbox, and which is gone.

use std::collections::BTreeSet;

use pplx_space_accounts::{OrgId, UserId};
use pplx_space_db_test_fixtures::plan::{PLAN_CACHE_MODES, explain_prepared};
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, pg_test_db};
use pplx_space_postgres_pool::{Db, Executor};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

use crate::in_use_tests::{new_sandbox, wait_until_blocked};
use crate::{
    NewVolume, VolumeRows, count_expired_volumes, delete_volume, insert_volume, lock_volume_owner,
    org_volume_rows, prune_expired_volumes, user_volume_rows, volume_by_id,
};

/// A new volume of the seed user, `hours` old.
async fn volume(pool: &PgPool, hours: i32) -> TestResult<Uuid> {
    let id = Uuid::now_v7();
    let new = NewVolume {
        id,
        org_id: OrgId::from_uuid(SEED_ORG_ID),
        user_id: UserId::from_uuid(SEED_USER_ID),
        tenant_id: None,
        created_by: None,
        limit_mib: 1,
    };
    insert_volume(pool, &new).await?;
    sqlx::query(sql!(
        "UPDATE volumes SET created_at = now() - make_interval(hours => $2) WHERE id = $1"
    ))
    .bind(id)
    .bind(hours)
    .execute(pool)
    .await?;
    Ok(id)
}

const OLD: i32 = 721;

async fn attachment(
    executor: impl Executor<'_>,
    volume_id: Uuid,
    sandbox_id: Uuid,
    detached: bool,
) -> TestResult {
    sqlx::query(sql!(
        "INSERT INTO volume_attachments
             (id, volume_id, sandbox_id, access, slot, detached_at)
         VALUES ($1, $2, $3, 'write', 0, CASE WHEN $4 THEN now() END)"
    ))
    .bind(Uuid::now_v7())
    .bind(volume_id)
    .bind(sandbox_id)
    .bind(detached)
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}

async fn mount(
    executor: impl Executor<'_>,
    volume_id: Uuid,
    sandbox_id: Uuid,
    mounted: bool,
    unmounted: bool,
) -> TestResult {
    sqlx::query(sql!(
        "INSERT INTO sandbox_mounts
             (id, sandbox_id, path, source_type, volume_id, access, operation_id,
              mounted_at, unmounted_at)
         VALUES ($1, $2, '/data', 'volume', $3, 'write', $4,
                 CASE WHEN $5 THEN now() END, CASE WHEN $6 THEN now() END)"
    ))
    .bind(Uuid::now_v7())
    .bind(sandbox_id)
    .bind(volume_id)
    .bind(Uuid::now_v7())
    .bind(mounted)
    .bind(unmounted)
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}

/// Whether the read finds the volume, and what the lock says: `None` when it
/// finds no volume, else whether the volume is free. Both must agree on
/// whether the volume is there.
async fn seen(pool: &PgPool, id: Uuid) -> TestResult<Option<bool>> {
    let org = OrgId::from_uuid(SEED_ORG_ID);
    let read = volume_by_id(pool, org, id).await?;
    let mut tx = Db::from(pool.clone()).begin().await?;
    let locked = lock_volume_owner(&mut tx, org, id).await?;
    tx.rollback().await?;
    assert_eq!(read.is_some(), locked.is_some(), "read and lock disagree");
    Ok(locked.map(|row| row.free))
}

async fn rows(pool: &PgPool) -> TestResult<(VolumeRows, VolumeRows)> {
    Ok((
        user_volume_rows(pool, UserId::from_uuid(SEED_USER_ID)).await?,
        org_volume_rows(pool, OrgId::from_uuid(SEED_ORG_ID)).await?,
    ))
}

#[tokio::test]
async fn an_open_attachment_keeps_a_volume_in_use() -> TestResult {
    let db = pg_test_db().await?;
    let sandbox = new_sandbox(&db.pool).await?;
    let open = volume(&db.pool, OLD).await?;
    attachment(&db.pool, open, sandbox, false).await?;
    let detached = volume(&db.pool, OLD).await?;
    attachment(&db.pool, detached, sandbox, true).await?;

    assert_eq!(seen(&db.pool, open).await?, Some(false));
    assert_eq!(seen(&db.pool, detached).await?, None);
    Ok(())
}

/// A mount that is not unmounted holds the volume, whether or not it has
/// succeeded yet, and also when its sandbox has no row.
#[tokio::test]
async fn a_live_mount_keeps_a_volume_in_use() -> TestResult {
    let db = pg_test_db().await?;
    for mounted in [false, true] {
        let id = volume(&db.pool, OLD).await?;
        mount(&db.pool, id, Uuid::now_v7(), mounted, false).await?;
        assert_eq!(seen(&db.pool, id).await?, Some(false), "mounted: {mounted}");
    }
    Ok(())
}

/// After a mount has ended, the volume stays for as long as the sandbox it
/// succeeded in has its row. A mount that never succeeded ties nothing.
#[tokio::test]
async fn only_a_successful_mount_ties_a_volume_and_only_while_its_sandbox_exists() -> TestResult {
    let db = pg_test_db().await?;
    let sandbox = new_sandbox(&db.pool).await?;
    let tied = volume(&db.pool, OLD).await?;
    mount(&db.pool, tied, sandbox, true, true).await?;
    let other = new_sandbox(&db.pool).await?;
    let failed = volume(&db.pool, OLD).await?;
    mount(&db.pool, failed, other, false, true).await?;

    assert_eq!(seen(&db.pool, tied).await?, Some(true));
    assert_eq!(seen(&db.pool, failed).await?, None);

    sqlx::query(sql!("DELETE FROM sandboxes WHERE id = $1"))
        .bind(sandbox)
        .execute(&db.pool)
        .await?;
    assert_eq!(seen(&db.pool, tied).await?, None);
    Ok(())
}

#[tokio::test]
async fn a_volume_that_a_delete_has_started_on_is_not_read() -> TestResult {
    let db = pg_test_db().await?;
    let requested = volume(&db.pool, 0).await?;
    let deleted = volume(&db.pool, 0).await?;
    let kept = volume(&db.pool, 0).await?;
    sqlx::query(sql!(
        "UPDATE volumes SET delete_requested_at = now() WHERE id = $1"
    ))
    .bind(requested)
    .execute(&db.pool)
    .await?;
    sqlx::query(sql!(
        "UPDATE volumes SET delete_requested_at = now(), deleted_at = now() WHERE id = $1"
    ))
    .bind(deleted)
    .execute(&db.pool)
    .await?;

    assert_eq!(seen(&db.pool, requested).await?, None);
    assert_eq!(seen(&db.pool, deleted).await?, None);
    assert_eq!(seen(&db.pool, kept).await?, Some(true));
    Ok(())
}

/// New rows carry `bind_state = 'kept'` and the nil sandbox so that the expiry
/// pass of an older release leaves them. The reads must not take that for use.
#[tokio::test]
async fn the_reads_ignore_the_bind_columns() -> TestResult {
    let db = pg_test_db().await?;
    let young = volume(&db.pool, 0).await?;
    let old = volume(&db.pool, OLD).await?;
    sqlx::query(sql!(
        "UPDATE volumes SET bind_state = 'kept', bound_sandbox_id = $1"
    ))
    .bind(Uuid::nil())
    .execute(&db.pool)
    .await?;

    assert_eq!(seen(&db.pool, young).await?, Some(true));
    assert_eq!(seen(&db.pool, old).await?, None);
    sqlx::query(sql!("DELETE FROM volumes WHERE id = $1"))
        .bind(young)
        .execute(&db.pool)
        .await?;
    assert_eq!(
        rows(&db.pool).await?,
        (VolumeRows::ExpiredOnly, VolumeRows::ExpiredOnly)
    );
    Ok(())
}

/// Put one row that refers to volume `id` into `table`, and nothing that
/// refers to it into another table.
async fn history_row(pool: &PgPool, table: &str, id: Uuid) -> TestResult {
    let sandbox = new_sandbox(pool).await?;
    let insert = match table {
        "sandbox_mounts" => return mount(pool, id, sandbox, false, true).await,
        "volume_attachments" => return attachment(pool, id, sandbox, true).await,
        "volume_layers" => sql!(
            "INSERT INTO volume_layers
                 (id, volume_id, storage_type, storage_location, size_bytes, content_sha256,
                  source_node_id)
             VALUES ($3, $1, 's3', '{\"bucket\": \"b\", \"object_key\": \"k\"}', 1, '\\x00', $2)"
        ),
        // A layer of this volume would be history of its own.
        "volume_snapshots" => {
            sqlx::query(sql!(
                "ALTER TABLE volume_snapshots DROP CONSTRAINT volume_snapshots_layer_id_fkey"
            ))
            .execute(pool)
            .await?;
            sql!(
                "INSERT INTO volume_snapshots (id, volume_id, layer_id, artifact_origin)
                 VALUES ($3, $1, $2, 'snapshot')"
            )
        }
        "volume_mounts" => sql!(
            "INSERT INTO volume_mounts (volume_id, org_id, sandbox_id, path, access, operation_id)
             SELECT id, org_id, $2, '/data', 'write', $3 FROM volumes WHERE id = $1"
        ),
        "volume_device_slots" => sql!(
            "INSERT INTO volume_device_slots (volume_id, sandbox_id, slot, created_at)
             VALUES ($1, $2, 0, now())"
        ),
        other => return Err(format!("no history row for {other}").into()),
    };
    // The two old tables take a row only for the sandbox a volume is bound to.
    if matches!(table, "volume_mounts" | "volume_device_slots") {
        sqlx::query(sql!(
            "UPDATE volumes SET bind_state = 'attached', bound_sandbox_id = $2 WHERE id = $1"
        ))
        .bind(id)
        .bind(sandbox)
        .execute(pool)
        .await?;
    }
    let insert = sqlx::query(insert).bind(id).bind(sandbox);
    insert.bind(Uuid::now_v7()).execute(pool).await?;
    Ok(())
}

/// An owner whose only volume cannot be removed by expiry is not told that
/// expiry will remove it.
#[tokio::test]
async fn an_expired_volume_with_history_or_a_started_delete_counts_as_live() -> TestResult {
    let expired_only = (VolumeRows::ExpiredOnly, VolumeRows::ExpiredOnly);
    let live = (VolumeRows::Live, VolumeRows::Live);
    let tables = [
        "sandbox_mounts",
        "volume_attachments",
        "volume_layers",
        "volume_snapshots",
        "volume_mounts",
        "volume_device_slots",
    ];
    for table in tables {
        let db = pg_test_db().await?;
        let id = volume(&db.pool, OLD).await?;
        assert_eq!(rows(&db.pool).await?, expired_only, "{table}");
        history_row(&db.pool, table, id).await?;
        assert_eq!(seen(&db.pool, id).await?, None, "{table}");
        assert_eq!(rows(&db.pool).await?, live, "{table}");
    }
    // A table added to the question needs its own case above.
    let history = crate::HISTORY_SQL.to_ascii_lowercase();
    let words: Vec<_> = history.split_whitespace().collect();
    let asked: BTreeSet<_> = words
        .windows(2)
        .filter(|pair| matches!(pair[0], "from" | "join"))
        .map(|pair| pair[1])
        .collect();
    assert_eq!(asked, BTreeSet::from(tables));

    let db = pg_test_db().await?;
    // So does a table that can refer to a volume, unless it is excepted here
    // by name, with the reason.
    let excepted: &[(&str, &str)] = &[];
    let referring: Vec<String> = sqlx::query_scalar(sql!(
        "SELECT DISTINCT conrelid::regclass::text FROM pg_constraint
          WHERE contype = 'f' AND confrelid = 'volumes'::regclass"
    ))
    .fetch_all(&db.pool)
    .await?;
    let unasked: Vec<_> = referring
        .iter()
        .map(String::as_str)
        .filter(|table| !tables.contains(table))
        .filter(|table| excepted.iter().all(|(name, _)| name != table))
        .collect();
    assert_eq!(unasked, Vec::<&str>::new(), "tables that refer to volumes");
    let id = volume(&db.pool, OLD).await?;
    sqlx::query(sql!(
        "UPDATE volumes SET delete_requested_at = now(), deleted_at = now() WHERE id = $1"
    ))
    .bind(id)
    .execute(&db.pool)
    .await?;
    assert_eq!(rows(&db.pool).await?, live);
    Ok(())
}

/// What the expiry statements cost beside as many held volumes, each with an
/// open attachment and a live mount: no more than a few rows handled for each
/// volume, at two sizes of backlog, so neither table is read once per volume.
#[tokio::test]
async fn the_expiry_statements_cost_in_proportion_to_the_backlog() -> TestResult {
    const BACKLOGS: [i32; 2] = [300, 3_000];
    let statements = [
        ("count", crate::COUNT_QUERY.as_str(), "", ""),
        ("prune", crate::PRUNE_QUERY.as_str(), "(bigint)", "(1000)"),
    ];
    for (name, statement, parameters, arguments) in statements {
        for plan_cache_mode in PLAN_CACHE_MODES {
            let mut handled = Vec::new();
            for backlog in BACKLOGS {
                let db = pg_test_db().await?;
                backlog_beside_held(&db.pool, backlog).await?;
                let prepare = format!("PREPARE plan_under_test{parameters} AS {statement}");
                let execute = format!("EXECUTE plan_under_test{arguments}");
                let plan = explain_prepared(&db.pool, &prepare, &execute, plan_cache_mode).await?;
                let bound = 20.0 * f64::from(backlog);
                assert!(
                    plan.rows_handled() <= bound,
                    "{name}, {backlog} expired ({plan_cache_mode}):{}",
                    plan.outline()
                );
                handled.push(plan.rows_handled());
            }
            // Ten times the volumes: about ten times the rows, not a hundred.
            assert!(
                handled[1] <= 20.0 * handled[0],
                "{name} ({plan_cache_mode}): {handled:?}"
            );
        }
    }
    Ok(())
}

/// `count` expired volumes, and as many as old that an open attachment and a
/// live mount hold.
async fn backlog_beside_held(pool: &PgPool, count: i32) -> TestResult {
    let expired = sql!(
        "INSERT INTO volumes (id, org_id, user_id, limit_mib, created_at)
         SELECT gen_random_uuid(), $1, $2, 1, now() - INTERVAL '721 hours'
           FROM generate_series(1, $3)"
    );
    let held = sql!(
        "WITH held AS (
             INSERT INTO volumes (id, org_id, user_id, limit_mib, created_at)
             SELECT gen_random_uuid(), $1, $2, 1, now() - INTERVAL '721 hours'
               FROM generate_series(1, $3)
             RETURNING id
         ), attached AS (
             INSERT INTO volume_attachments (id, volume_id, sandbox_id, access, slot)
             SELECT gen_random_uuid(), id, gen_random_uuid(), 'write', 0 FROM held
         )
         INSERT INTO sandbox_mounts
             (id, sandbox_id, path, source_type, volume_id, access, operation_id)
         SELECT gen_random_uuid(), gen_random_uuid(), '/data', 'volume', id, 'write',
                gen_random_uuid()
           FROM held"
    );
    for insert in [expired, held] {
        sqlx::query(insert)
            .bind(SEED_ORG_ID)
            .bind(SEED_USER_ID)
            .bind(count)
            .execute(pool)
            .await?;
    }
    sqlx::query(sql!(
        "ANALYZE volumes, volume_mounts, volume_attachments, sandbox_mounts"
    ))
    .execute(pool)
    .await?;
    Ok(())
}

/// The lock judges after it has the row. An expired volume that another
/// transaction is mounting is in use once that transaction commits.
#[tokio::test]
async fn the_lock_judges_a_volume_after_it_has_waited_for_it() -> TestResult {
    let db = pg_test_db().await?;
    let id = volume(&db.pool, OLD).await?;
    let sandbox = new_sandbox(&db.pool).await?;
    let mut holder = db.pool.begin().await?;
    mount(&mut *holder, id, sandbox, false, false).await?;
    let pool = db.pool.clone();
    let lock = tokio::spawn(async move {
        let mut tx = Db::from(pool).begin().await?;
        let locked = lock_volume_owner(&mut tx, OrgId::from_uuid(SEED_ORG_ID), id).await?;
        tx.rollback().await?;
        Ok::<_, pplx_space_postgres_pool::DbError>(locked)
    });
    let waited = wait_until_blocked(&mut *holder, || lock.is_finished()).await;
    holder.commit().await?;
    let locked = lock.await.expect("lock task")?;
    assert_eq!(waited, Ok(()));
    assert_eq!(locked.map(|row| row.free), Some(false));
    Ok(())
}

/// The delete and the expiry pass judge by the old columns, which say that
/// these volumes are available. They still leave one that the new tables hold.
#[tokio::test]
async fn the_delete_and_the_expiry_pass_leave_a_volume_in_use() -> TestResult {
    let db = pg_test_db().await?;
    let org = OrgId::from_uuid(SEED_ORG_ID);
    let sandbox = new_sandbox(&db.pool).await?;
    let attached = volume(&db.pool, 0).await?;
    attachment(&db.pool, attached, sandbox, false).await?;
    let mounted = volume(&db.pool, 0).await?;
    mount(&db.pool, mounted, sandbox, false, false).await?;

    assert!(!delete_volume(&db.pool, org, attached).await?);
    assert!(!delete_volume(&db.pool, org, mounted).await?);

    sqlx::query(sql!(
        "UPDATE volumes SET created_at = now() - make_interval(hours => $1)"
    ))
    .bind(OLD)
    .execute(&db.pool)
    .await?;
    assert_eq!(count_expired_volumes(&db.pool).await?, 0);
    assert_eq!(prune_expired_volumes(&db.pool, 10).await?, 0);
    assert_eq!(seen(&db.pool, attached).await?, Some(false));
    assert_eq!(seen(&db.pool, mounted).await?, Some(false));
    Ok(())
}
