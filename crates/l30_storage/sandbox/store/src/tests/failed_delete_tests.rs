//! What a failed delete puts back on the sandbox row: always its lifecycle,
//! and its `lifecycle_changed_at` only where a suspend capture is compared
//! with it.
use super::*;
use crate::delete::{DeletingMark, mark_deleting_with_undo, restore_after_failed_delete};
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

async fn mark(pool: &PgPool, id: SandboxId) -> TestResult<DeletingMark> {
    Ok(mark_deleting_with_undo(&mut *pool.acquire().await?, id)
        .await?
        .ok_or("the sandbox is missing")?)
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
    assert_eq!(second.previous_changed_at, first.marked_at);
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
