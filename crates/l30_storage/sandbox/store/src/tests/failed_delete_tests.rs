//! What a failed delete puts back on the sandbox row: always its lifecycle,
//! and its `lifecycle_changed_at` and evacuation marker only where a suspend
//! capture is compared with that stamp.
use super::*;
use crate::delete::{DeletingMark, mark_deleting_with_undo, restore_after_failed_delete};
use pplx_space_durations::PositiveDuration;
use pplx_space_node_test_fixtures::insert_ready_worker_node;
use pplx_space_postgres_pool::Db;
use time::OffsetDateTime;

async fn lifecycle_and_stamp(
    pool: &PgPool,
    id: SandboxId,
) -> TestResult<(SandboxLifecycle, OffsetDateTime)> {
    let (lifecycle, stamp) = sqlx::query_as::<_, (String, OffsetDateTime)>(sql!(
        "SELECT lifecycle, lifecycle_changed_at FROM sandboxes WHERE id = $1"
    ))
    .bind(id)
    .fetch_one(pool)
    .await?;
    Ok((lifecycle.parse()?, stamp))
}

async fn evacuation_target(pool: &PgPool, id: SandboxId) -> TestResult<Option<String>> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT evacuation_restore_target FROM sandboxes WHERE id = $1"
    ))
    .bind(id)
    .fetch_one(pool)
    .await?)
}

async fn mark(pool: &PgPool, id: SandboxId) -> TestResult<DeletingMark> {
    let mut tx = pool.begin().await?;
    let mark = mark_deleting_with_undo(&mut *tx, id).await?;
    tx.commit().await?;
    Ok(mark.ok_or("the sandbox is missing")?)
}

/// Deletes that fail one after another leave the stamp the row had before the
/// first, for each lifecycle whose suspend capture is compared with it. Every
/// other lifecycle, `restoring` above all, keeps the new stamp.
#[tokio::test(flavor = "current_thread")]
async fn failed_deletes_keep_the_stamp_only_where_a_capture_is_compared_with_it() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    for &lifecycle in SandboxLifecycle::all() {
        if lifecycle == SandboxLifecycle::Deleting {
            continue;
        }
        let id = SandboxId::from_uuid(insert_sandbox(pool, None, lifecycle.as_str()).await?);
        let (_, before) = lifecycle_and_stamp(pool, id).await?;
        for _ in 0..3 {
            let mark = mark(pool, id).await?;
            assert!(
                restore_after_failed_delete(&Db::from(pool.clone()), id, lifecycle, Some(mark))
                    .await?
            );
        }

        let (restored, after) = lifecycle_and_stamp(pool, id).await?;
        assert_eq!(restored, lifecycle);
        // No evacuation claimed the row, so the undo must not say one did.
        assert_eq!(evacuation_target(pool, id).await?, None);
        let keeps = matches!(
            lifecycle,
            SandboxLifecycle::Started
                | SandboxLifecycle::Paused
                | SandboxLifecycle::Suspending
                | SandboxLifecycle::Suspended
        );
        if keeps {
            assert_eq!(after, before, "{lifecycle:?}");
        } else {
            assert!(after > before, "{lifecycle:?}");
        }
    }
    Ok(())
}

/// A delete whose mark another delete has replaced can't vouch for what
/// happened to the row in between, so it puts back the lifecycle with a new
/// stamp.
#[tokio::test(flavor = "current_thread")]
async fn a_failed_delete_keeps_the_new_stamp_when_its_mark_was_replaced() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = SandboxId::from_uuid(insert_sandbox(pool, None, "started").await?);
    let first = mark(pool, id).await?;
    let second = mark(pool, id).await?;
    assert_eq!(second.before.lifecycle_changed_at, first.marked_at);
    assert!(second.marked_at > first.marked_at);

    assert!(
        restore_after_failed_delete(
            &Db::from(pool.clone()),
            id,
            SandboxLifecycle::Started,
            Some(first),
        )
        .await?
    );

    let (lifecycle, stamp) = lifecycle_and_stamp(pool, id).await?;
    assert_eq!(lifecycle, SandboxLifecycle::Started);
    assert!(stamp > second.marked_at);
    Ok(())
}

/// A row that already left `deleting` is not touched, stamp included.
#[tokio::test(flavor = "current_thread")]
async fn a_failed_delete_leaves_a_row_that_left_deleting() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = SandboxId::from_uuid(insert_sandbox(pool, None, "started").await?);
    let mark = mark(pool, id).await?;
    let db = Db::from(pool.clone());
    assert!(restore_after_failed_delete(&db, id, SandboxLifecycle::Paused, None).await?);
    let before = lifecycle_and_stamp(pool, id).await?;

    assert!(!restore_after_failed_delete(&db, id, SandboxLifecycle::Started, Some(mark)).await?);

    assert_eq!(lifecycle_and_stamp(pool, id).await?, before);
    Ok(())
}

/// A forced drain's evacuation is past the drain's age limit but has a
/// capture that can still finish it, so the drain spares it. A failed delete
/// must not change that.
#[tokio::test(flavor = "current_thread")]
async fn a_failed_delete_leaves_an_aged_evacuation_with_a_capture_to_the_drain() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node_id = NodeId::new();
    insert_ready_worker_node(pool, node_id).await?;
    sqlx::query(sql!(
        "UPDATE nodes SET drain_phase = 'draining' WHERE id = $1"
    ))
    .bind(node_id)
    .execute(pool)
    .await?;
    let id = SandboxId::from_uuid(insert_sandbox(pool, None, "suspending").await?);
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET active_node_id = $2, placement = 'placed',
                evacuation_restore_target = 'started',
                lifecycle_changed_at = NOW() - INTERVAL '1 hour'
          WHERE id = $1"
    ))
    .bind(id)
    .bind(node_id)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO snapshots (id, sandbox_id, type, state, timestamp)
         VALUES (gen_random_uuid(), $1, 'full', 'ready', NOW() - INTERVAL '30 minutes')"
    ))
    .bind(id)
    .execute(pool)
    .await?;
    let age = PositiveDuration::new(std::time::Duration::from_secs(600)).ok_or("a zero age")?;
    let abandon =
        || crate::drain::abandon_stale_resident_sandboxes(pool, node_id, age, &["suspending"]);
    assert_eq!(abandon().await?, []);

    let mark = mark(pool, id).await?;
    assert!(
        restore_after_failed_delete(
            &Db::from(pool.clone()),
            id,
            SandboxLifecycle::Suspending,
            Some(mark),
        )
        .await?
    );

    assert_eq!(abandon().await?, []);
    assert_eq!(
        evacuation_target(pool, id).await?.as_deref(),
        Some("started")
    );
    Ok(())
}

/// An evacuated sandbox whose restore keeps failing waits out a backoff. A
/// failed delete must not start that over.
#[tokio::test(flavor = "current_thread")]
async fn a_failed_delete_keeps_an_evacuations_restore_backoff() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = SandboxId::from_uuid(insert_sandbox(pool, None, "suspended").await?);
    let backoff = || {
        sqlx::query_as::<_, (Option<String>, i32, Option<OffsetDateTime>)>(sql!(
            "SELECT evacuation_restore_target, restore_attempt_count, next_restore_attempt_at
               FROM sandboxes WHERE id = $1"
        ))
        .bind(id)
        .fetch_one(pool)
    };
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET evacuation_restore_target = 'started', restore_attempt_count = 3,
                next_restore_attempt_at = NOW() + INTERVAL '10 minutes'
          WHERE id = $1"
    ))
    .bind(id)
    .execute(pool)
    .await?;
    let before = backoff().await?;
    assert_eq!(before.1, 3);
    assert!(before.2.is_some());

    let mark = mark(pool, id).await?;
    assert_eq!(backoff().await?, (None, 0, None));
    assert!(
        restore_after_failed_delete(
            &Db::from(pool.clone()),
            id,
            SandboxLifecycle::Suspended,
            Some(mark),
        )
        .await?
    );

    assert_eq!(backoff().await?, before);
    Ok(())
}

/// A delete that got as far as unplacing the sandbox tore it down, even if the
/// sandbox was unplaced already and only `placement_changed_at` moved. Undoing it
/// must not hand an unfinished evacuation back to the drain, which would
/// restore the older backup the row still names.
#[tokio::test(flavor = "current_thread")]
async fn a_delete_that_failed_after_teardown_leaves_no_evacuation_to_restore() -> TestResult {
    use crate::pod_tracking::{
        unplace_after_pod_teardown, unplace_after_pod_teardown_preserving_placement_clock,
    };
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node_id = NodeId::new();
    insert_ready_worker_node(pool, node_id).await?;
    for (node, keep_clock) in [(Some(node_id), false), (Some(node_id), true), (None, false)] {
        let id = SandboxId::from_uuid(insert_sandbox(pool, None, "suspending").await?);
        sqlx::query(sql!(
            "UPDATE sandboxes
                SET active_node_id = $2,
                    placement = CASE WHEN $2 IS NULL THEN 'unplaced' ELSE 'placed' END,
                    evacuation_restore_target = 'started',
                    current_local_artifact_id = gen_random_uuid(),
                    current_local_artifact_kind = 'full',
                    current_local_artifact_origin = 'suspend'
              WHERE id = $1"
        ))
        .bind(id)
        .bind(node)
        .execute(pool)
        .await?;

        let mark = mark(pool, id).await?;
        let mut tx = pool.begin().await?;
        let unplaced = if keep_clock {
            unplace_after_pod_teardown_preserving_placement_clock(&mut *tx, id).await?
        } else {
            unplace_after_pod_teardown(&mut *tx, id).await?
        };
        assert!(unplaced);
        tx.commit().await?;
        let marked_at = mark.marked_at;
        assert!(
            restore_after_failed_delete(
                &Db::from(pool.clone()),
                id,
                SandboxLifecycle::Suspending,
                Some(mark),
            )
            .await?
        );

        let (lifecycle, stamp) = lifecycle_and_stamp(pool, id).await?;
        assert_eq!(lifecycle, SandboxLifecycle::Suspending);
        assert!(stamp > marked_at);
        assert_eq!(evacuation_target(pool, id).await?, None);
        assert_eq!(
            crate::drain::redrive_stranded_suspending_evacuations(pool).await?,
            []
        );
    }
    Ok(())
}
