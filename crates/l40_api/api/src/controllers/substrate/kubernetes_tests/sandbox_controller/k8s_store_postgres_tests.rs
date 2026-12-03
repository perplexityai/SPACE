//! The k8s store's post-wake update as the sandbox controller runs it.

use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::pg_test_db_with_max_connections;
use pplx_space_sandbox_store::row_locks;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;

use super::*;
use crate::controllers::substrate::kubernetes::test_fixtures::k8s_store_postgres_tests::{
    begin_user_restore, seed_sandbox, seed_started_on_node,
};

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

/// The data-plane wake signal cannot rely on the restore lease surviving
/// the post-wake flip: the `sandboxes_clear_restore_lease` BEFORE UPDATE
/// trigger nulls the lease inside any write that leaves the row
/// non-`restoring`, so the flip and the lease-clear land atomically. The
/// post-flip listener-rebind window is therefore only observable through
/// `lifecycle_changed_at` recency — which is what
/// `fetch_sandbox_wake_signal` must classify on.
#[tokio::test(flavor = "current_thread")]
async fn wake_signal_classifies_post_wake_flip_by_recency_not_lease() -> TestResult {
    use crate::controllers::sandbox::{POST_WAKE_LISTENER_REBIND_GRACE, fetch_sandbox_wake_signal};
    use pplx_space_sandbox_model::SandboxLifecycle;

    let fixture = pg_test_db_with_max_connections(2).await?;
    let sandbox_id = SandboxId::new();
    seed_sandbox(&fixture.pool, sandbox_id, SandboxLifecycle::Suspended).await?;

    // Claim a user restore lease through the real claim path.
    begin_user_restore(&fixture.pool, sandbox_id).await?;
    let lease_expires_at = stored_sandbox_record(&fixture.pool, sandbox_id)
        .await?
        .restore_lease_expires_at;
    assert!(
        lease_expires_at.is_some(),
        "user restore claim must install a restore lease"
    );

    // While `restoring`, the wake signal classifies as waking off the
    // lifecycle alone.
    let signal = fetch_sandbox_wake_signal(
        &pplx_space_postgres_pool::Db::from(fixture.pool.clone()),
        sandbox_id,
    )
    .await?
    .expect("sandbox row must exist");
    assert_eq!(signal.lifecycle, Some(SandboxLifecycle::Restoring));
    assert!(
        signal.is_plausibly_waking(),
        "restoring row must classify as waking"
    );

    // Finalize the wake through the wake's real completion CAS, as
    // `complete_wake_lifecycle` calls it; the lease-clear and
    // lifecycle-changed-at triggers fire inside this UPDATE.
    assert!(
        pplx_space_sandbox_store::wake::complete_wake(&fixture.pool, sandbox_id, true).await?,
        "the wake's completion CAS must move the `restoring` row to `started`"
    );

    let woken = stored_sandbox_record(&fixture.pool, sandbox_id).await?;
    assert_eq!(
        (woken.restore_lease_expires_at, woken.restore_lease_token),
        (None, None),
        "the lifecycle flip to `started` must clear the restore lease atomically"
    );

    // The just-woken row still classifies as waking — via flip recency,
    // with no lease left to consult.
    let signal = fetch_sandbox_wake_signal(
        &pplx_space_postgres_pool::Db::from(fixture.pool.clone()),
        sandbox_id,
    )
    .await?
    .expect("sandbox row must exist");
    assert_eq!(signal.lifecycle, Some(SandboxLifecycle::Started));
    assert!(
        signal.lifecycle_changed_recently,
        "the post-wake flip must register as a recent lifecycle change"
    );
    assert!(
        signal.is_plausibly_waking(),
        "just-woken started row must classify as waking via the recent flip"
    );

    // Once the flip ages past the listener-rebind grace, the same
    // `started` row is a genuine fault, not a wake in progress.
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET lifecycle_changed_at = NOW() - make_interval(secs => $1)
          WHERE id = $2"
    ))
    .bind(POST_WAKE_LISTENER_REBIND_GRACE.as_secs_f64() + 1.0)
    .bind(sandbox_id)
    .execute(&fixture.pool)
    .await?;
    let signal = fetch_sandbox_wake_signal(
        &pplx_space_postgres_pool::Db::from(fixture.pool.clone()),
        sandbox_id,
    )
    .await?
    .expect("sandbox row must exist");
    assert_eq!(signal.lifecycle, Some(SandboxLifecycle::Started));
    assert!(
        !signal.lifecycle_changed_recently && !signal.is_plausibly_waking(),
        "a settled started row past the rebind grace must classify as a fault"
    );

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn post_wake_update_does_not_resurrect_quarantined_sandbox() -> TestResult {
    use crate::controllers::sandbox::update_and_fetch_post_wake_sandbox;

    let fixture = pg_test_db_with_max_connections(2).await?;
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    seed_started_on_node(&fixture.pool, sandbox_id, node_id, "quarantining-node").await?;
    // The node publishes a quarantine hold for the row it runs.
    let quarantined = pplx_space_sandbox_store::ingest::mark_published_quarantined(
        &fixture.pool,
        node_id,
        serde_json::json!([{ "sandbox_id": sandbox_id, "from_lifecycle": "started" }]),
    )
    .await?;
    if quarantined != [sandbox_id] {
        return Err("the published quarantine did not flip the sandbox".into());
    }

    let err = update_and_fetch_post_wake_sandbox(
        &pplx_space_postgres_pool::Db::from(fixture.pool.clone()),
        sandbox_id,
        None,
    )
    .await
    .expect_err("quarantine must win the post-wake CAS");
    assert!(
        err.to_string().contains("lifecycle CAS"),
        "unexpected error: {err}"
    );

    let lifecycle: String = stored_sandbox_record(&fixture.pool, sandbox_id)
        .await?
        .lifecycle;
    assert_eq!(lifecycle, "quarantined");

    Ok(())
}

/// The sandbox's `sandboxes` row as the store's by-id `get` reads it.
async fn stored_sandbox_record(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
) -> TestResult<pplx_space_sandbox_store::SandboxRecord> {
    Ok(pplx_space_sandbox_store::get(pool, sandbox_id)
        .await?
        .ok_or("the sandboxes row is missing")?)
}
