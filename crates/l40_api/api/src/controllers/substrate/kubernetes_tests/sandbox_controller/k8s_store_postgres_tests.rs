//! The k8s store's post-wake update as the sandbox controller runs it.

use pplx_space_db_test_fixtures::pg_test_db_with_max_connections;
use pplx_space_sandbox_store::row_locks;
use pplx_space_test_env::TestResult;

use super::*;
use crate::controllers::substrate::kubernetes::test_fixtures::k8s_store_postgres_tests::seed_sandbox;

/// A contended post-wake update must NOT be retryable, even though every rule
/// in this PR says to classify a contended `UPDATE`.
///
/// It is the documented exception: by the time this statement runs the warm
/// slot is claimed, bound and prepared and the pod is running, and `create`
/// mints a fresh `SandboxId` per request with no idempotency key — so a 503
/// here has the caller claim a second slot and start a second sandbox while
/// the first stays `started` under an id they never see.
///
/// Asserted because nothing else protects it. The exception is carried by a
/// comment, and a comment is exactly what a later reader "fixes" when every
/// sibling statement around it is classified — this is the arm whose own
/// if/else twin was already documented and which got classified anyway.
#[tokio::test]
async fn a_contended_post_wake_update_is_not_retryable() -> TestResult {
    use crate::controllers::sandbox::update_and_fetch_post_wake_sandbox;

    let db = pg_test_db_with_max_connections(2).await?;
    let sandbox_id = SandboxId::new();
    // `paused`, the lifecycle the pooled claim inserts, so the update's guard
    // admits the row and the update waits on the held lock. A refused
    // lifecycle is skipped on its visible version without waiting, and the
    // update returns the CAS-miss 500 without ever reaching the lock.
    seed_sandbox(&db.pool, sandbox_id, SandboxLifecycle::Paused).await?;

    // A bounded pool so the held row lock aborts rather than blocking.
    let bounded = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .after_connect(|conn, _| {
            Box::pin(async move {
                sqlx::query("SET lock_timeout = '150ms'")
                    .execute(conn)
                    .await?;
                Ok(())
            })
        })
        .connect(&db.database_url)
        .await?;

    let mut blocker = db.pool.begin().await?;
    row_locks::lock_lifecycle(&mut *blocker, sandbox_id)
        .await?
        .ok_or("the sandboxes row is missing")?;

    let error = update_and_fetch_post_wake_sandbox(
        &pplx_space_postgres_pool::Db::from(bounded.clone()),
        sandbox_id,
        None,
    )
    .await
    .expect_err("the held row lock must abort the post-wake update");
    assert_eq!(
        error.status(),
        axum::http::StatusCode::INTERNAL_SERVER_ERROR,
        "a retryable 503 here provisions a second sandbox: {error}"
    );
    assert!(
        !error.is_lock_contention(),
        "the contention marking would reach the surface as a retryable 503"
    );
    // The lock abort's own message, not the CAS miss's: the update reached
    // the held lock.
    assert!(
        error
            .to_string()
            .starts_with("pooled sandbox post-wake update failed"),
        "the update must reach the held row lock: {error}"
    );

    blocker.rollback().await?;
    Ok(())
}
