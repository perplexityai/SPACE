//! Each [`crate::aged`] scenario moves exactly the timestamp it names, on
//! exactly the rows it names, read back through `pplx-space-sandbox-store`.

use pplx_space_db_test_fixtures::pg_test_db;
use pplx_space_node_model::SubstrateKind;
use pplx_space_postgres_pool::DbErrorKind;
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_sandbox_store::{debug_reads, get, restore_lease};
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

use super::CLOCK_SLACK;
use crate::{ExecutionSeed, SandboxSeed, aged, seed_execution, seed_sandbox};

async fn executions(
    pool: &PgPool,
    sandbox_id: SandboxId,
) -> TestResult<Vec<debug_reads::ExecutionRow>> {
    let mut rows = debug_reads::executions(pool, sandbox_id).await?;
    rows.sort_by_key(|row| row.generation);
    Ok(rows)
}

fn assert_about(actual: time::OffsetDateTime, expected: time::OffsetDateTime) {
    assert!(
        (actual - expected).abs() < CLOCK_SLACK,
        "{actual}, expected about {expected}"
    );
}

/// A Kubernetes sandbox with an active execution at generation 2 and a
/// retired one at generation 1.
async fn with_two_executions(pool: &PgPool) -> TestResult<SandboxId> {
    let sandbox_id = seed_sandbox(
        pool,
        SandboxSeed {
            managed_by: SubstrateKind::Kubernetes,
            lifecycle: SandboxLifecycle::Started.into(),
            ..SandboxSeed::default()
        },
    )
    .await?;
    for (generation, active) in [(1, false), (2, true)] {
        seed_execution(
            pool,
            sandbox_id,
            ExecutionSeed {
                generation,
                active,
                state: if active { "running" } else { "replaced" }.to_owned(),
                ..ExecutionSeed::default()
            },
        )
        .await?;
    }
    Ok(sandbox_id)
}

#[tokio::test(flavor = "current_thread")]
async fn execution_idle_past_ownership_ttl_backdates_only_that_generation() -> TestResult {
    let db = pg_test_db().await?;
    let sandbox_id = with_two_executions(&db.pool).await?;
    let before = executions(&db.pool, sandbox_id).await?;

    aged::execution_idle_past_ownership_ttl(&db.pool, sandbox_id, 2).await?;
    assert_eq!(
        aged::execution_idle_past_ownership_ttl(&db.pool, sandbox_id, 3)
            .await
            .err()
            .map(|error| error.kind()),
        Some(DbErrorKind::NotFound)
    );

    let after = executions(&db.pool, sandbox_id).await?;
    assert_eq!(after[0].updated_at, before[0].updated_at);
    assert_about(
        after[1].updated_at,
        before[1].updated_at - time::Duration::seconds(301),
    );
    assert_eq!(after[1].created_at, before[1].created_at);
    // Past the 300 s ownership window, as the restore claim reads it.
    let ownership = restore_lease::restore_ownership_snapshot(&db.pool, sandbox_id, 300)
        .await?
        .ok_or("missing")?;
    assert!(ownership.execution_remaining_secs <= 0.0, "{ownership:?}");
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn executions_idle_for_an_hour_backdates_every_execution_of_the_sandbox() -> TestResult {
    let db = pg_test_db().await?;
    let sandbox_id = with_two_executions(&db.pool).await?;
    let other = with_two_executions(&db.pool).await?;
    let before = executions(&db.pool, sandbox_id).await?;
    let other_before = executions(&db.pool, other).await?;

    aged::executions_idle_for_an_hour(&db.pool, sandbox_id).await?;
    assert_eq!(
        aged::executions_idle_for_an_hour(&db.pool, SandboxId::new())
            .await
            .err()
            .map(|error| error.kind()),
        Some(DbErrorKind::NotFound)
    );

    let after = executions(&db.pool, sandbox_id).await?;
    assert_eq!(
        after.iter().map(|row| row.generation).collect::<Vec<_>>(),
        [1, 2]
    );
    for (after, before) in after.iter().zip(&before) {
        assert_about(
            after.updated_at,
            before.updated_at - time::Duration::hours(1),
        );
        assert_eq!(after.created_at, before.created_at);
    }
    let other_after = executions(&db.pool, other).await?;
    assert_eq!(
        other_after
            .iter()
            .map(|row| row.updated_at)
            .collect::<Vec<_>>(),
        other_before
            .iter()
            .map(|row| row.updated_at)
            .collect::<Vec<_>>(),
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn active_execution_claimed_ten_minutes_ago_backdates_only_the_active_claim() -> TestResult {
    let db = pg_test_db().await?;
    let sandbox_id = with_two_executions(&db.pool).await?;
    let before = executions(&db.pool, sandbox_id).await?;

    aged::active_execution_claimed_ten_minutes_ago(&db.pool, sandbox_id).await?;
    assert_eq!(
        aged::active_execution_claimed_ten_minutes_ago(&db.pool, SandboxId::new())
            .await
            .err()
            .map(|error| error.kind()),
        Some(DbErrorKind::NotFound)
    );

    let after = executions(&db.pool, sandbox_id).await?;
    assert_eq!(after[0].created_at, before[0].created_at, "retired");
    assert_about(
        after[1].created_at,
        before[1].created_at - time::Duration::minutes(10),
    );
    assert_eq!(after[1].updated_at, before[1].updated_at);
    Ok(())
}

/// A `suspended` row a user restore claimed for a minute.
async fn claimed_restore(pool: &PgPool) -> TestResult<(SandboxId, Uuid)> {
    let sandbox_id = seed_sandbox(
        pool,
        SandboxSeed {
            managed_by: SubstrateKind::Kubernetes,
            lifecycle: SandboxLifecycle::Suspended.into(),
            ..SandboxSeed::default()
        },
    )
    .await?;
    let token = Uuid::now_v7();
    restore_lease::claim_user_restore(pool, sandbox_id, 60, token, 0, None)
        .await?
        .ok_or("the restore claim lost")?;
    Ok((sandbox_id, token))
}

#[tokio::test(flavor = "current_thread")]
async fn restore_lease_nearly_lapsed_moves_only_the_expiry() -> TestResult {
    let db = pg_test_db().await?;
    let (sandbox_id, token) = claimed_restore(&db.pool).await?;

    aged::restore_lease_nearly_lapsed(&db.pool, sandbox_id).await?;
    assert_eq!(
        aged::restore_lease_nearly_lapsed(&db.pool, SandboxId::new())
            .await
            .err()
            .map(|error| error.kind()),
        Some(DbErrorKind::NotFound)
    );

    let row = get(&db.pool, sandbox_id).await?.ok_or("missing")?;
    assert_eq!(row.lifecycle, "restoring");
    assert_eq!(row.restore_lease_token, Some(token));
    // The `updated_at` trigger stamps the statement's `NOW()`.
    assert_eq!(
        row.restore_lease_expires_at,
        Some(row.updated_at + time::Duration::milliseconds(300))
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn restore_lease_taken_over_replaces_only_the_token() -> TestResult {
    let db = pg_test_db().await?;
    let (sandbox_id, token) = claimed_restore(&db.pool).await?;
    let before = get(&db.pool, sandbox_id).await?.ok_or("missing")?;
    let takeover = Uuid::now_v7();

    aged::restore_lease_taken_over(&db.pool, sandbox_id, takeover).await?;
    assert_eq!(
        aged::restore_lease_taken_over(&db.pool, SandboxId::new(), takeover)
            .await
            .err()
            .map(|error| error.kind()),
        Some(DbErrorKind::NotFound)
    );

    let row = get(&db.pool, sandbox_id).await?.ok_or("missing")?;
    assert_ne!(takeover, token);
    assert_eq!(row.restore_lease_token, Some(takeover));
    assert_eq!(
        row.restore_lease_expires_at,
        before.restore_lease_expires_at
    );
    assert_eq!(
        (row.lifecycle, row.lifecycle_changed_at),
        (before.lifecycle, before.lifecycle_changed_at)
    );
    Ok(())
}

/// The kind of error `result` failed with, if it failed.
fn error_kind<T>(result: Result<T, crate::DbError>) -> Option<DbErrorKind> {
    result.err().map(|error| error.kind())
}

/// A Direct `started` row on a fresh node, as [`seed_sandbox`] leaves it.
async fn started_row(pool: &PgPool) -> TestResult<SandboxId> {
    Ok(seed_sandbox(
        pool,
        SandboxSeed {
            lifecycle: SandboxLifecycle::Started.into(),
            placement: crate::Placement::OnNode,
            active_node_id: Some(pplx_space_accounts::NodeId::new()),
            placement_changed_at: Some(crate::DbTime::Now),
            ..SandboxSeed::default()
        },
    )
    .await?)
}

#[tokio::test(flavor = "current_thread")]
async fn restore_lease_lapsed_moves_only_the_expiry_into_the_past() -> TestResult {
    let db = pg_test_db().await?;
    let (sandbox_id, token) = claimed_restore(&db.pool).await?;
    let before = get(&db.pool, sandbox_id).await?.ok_or("missing")?;

    aged::restore_lease_lapsed(&db.pool, sandbox_id).await?;
    assert_eq!(
        error_kind(aged::restore_lease_lapsed(&db.pool, SandboxId::new()).await),
        Some(DbErrorKind::NotFound)
    );

    let row = get(&db.pool, sandbox_id).await?.ok_or("missing")?;
    assert_eq!(row.restore_lease_token, Some(token));
    assert_eq!(
        row.restore_lease_expires_at,
        Some(row.updated_at - time::Duration::seconds(1))
    );
    assert_eq!(
        (row.lifecycle, row.lifecycle_changed_at),
        (before.lifecycle, before.lifecycle_changed_at)
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn each_lifecycle_and_placement_age_backdates_only_its_column() -> TestResult {
    let db = pg_test_db().await?;
    let lifecycle_an_hour = started_row(&db.pool).await?;
    let lifecycle_100_seconds = started_row(&db.pool).await?;
    let placed_a_minute = started_row(&db.pool).await?;
    let before = get(&db.pool, placed_a_minute).await?.ok_or("missing")?;

    aged::lifecycle_changed_an_hour_ago(&db.pool, lifecycle_an_hour).await?;
    aged::lifecycle_changed_100_seconds_ago(&db.pool, lifecycle_100_seconds).await?;
    aged::placed_a_minute_ago(&db.pool, placed_a_minute).await?;
    let missing = SandboxId::new();
    assert_eq!(
        [
            error_kind(aged::lifecycle_changed_an_hour_ago(&db.pool, missing).await),
            error_kind(aged::lifecycle_changed_100_seconds_ago(&db.pool, missing).await),
            error_kind(aged::placed_a_minute_ago(&db.pool, missing).await),
        ],
        [Some(DbErrorKind::NotFound); 3]
    );

    // Each statement's `NOW()` is the `updated_at` its trigger stamps.
    let row = get(&db.pool, lifecycle_an_hour).await?.ok_or("missing")?;
    assert_eq!(
        row.lifecycle_changed_at,
        row.updated_at - time::Duration::hours(1)
    );
    assert_eq!(row.lifecycle, "started");
    let row = get(&db.pool, lifecycle_100_seconds)
        .await?
        .ok_or("missing")?;
    assert_eq!(
        row.lifecycle_changed_at,
        row.updated_at - time::Duration::seconds(100)
    );
    let row = get(&db.pool, placed_a_minute).await?.ok_or("missing")?;
    assert_eq!(
        row.placement_changed_at,
        Some(row.updated_at - time::Duration::minutes(1))
    );
    assert_eq!(
        (row.lifecycle_changed_at, row.active_node_id),
        (before.lifecycle_changed_at, before.active_node_id)
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn created_at_sets_the_instant() -> TestResult {
    let db = pg_test_db().await?;
    let sandbox_id = started_row(&db.pool).await?;
    let at = time::OffsetDateTime::from_unix_timestamp(1_800_000_000)?;

    aged::created_at(&db.pool, sandbox_id, at).await?;
    assert_eq!(
        error_kind(aged::created_at(&db.pool, SandboxId::new(), at).await),
        Some(DbErrorKind::NotFound)
    );

    let row = get(&db.pool, sandbox_id).await?.ok_or("missing")?;
    assert_eq!(row.created_at, at);
    assert_eq!(row.lifecycle, "started");
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn suspend_claimed_a_minute_ago_and_used_since_orders_the_three_stamps() -> TestResult {
    let db = pg_test_db().await?;
    let sandbox_id = started_row(&db.pool).await?;

    aged::suspend_claimed_a_minute_ago_and_used_since(&db.pool, sandbox_id).await?;
    assert_eq!(
        error_kind(
            aged::suspend_claimed_a_minute_ago_and_used_since(&db.pool, SandboxId::new()).await
        ),
        Some(DbErrorKind::NotFound)
    );

    let row = get(&db.pool, sandbox_id).await?.ok_or("missing")?;
    let listed = pplx_space_sandbox_store::direct::sandbox_listing::by_id(&db.pool, sandbox_id)
        .await?
        .ok_or("missing")?;
    let now = row.updated_at;
    assert_eq!(row.lifecycle_changed_at, now - time::Duration::minutes(1));
    assert_eq!(
        (listed.last_command_at, listed.last_access_at),
        (
            Some(now - time::Duration::seconds(30)),
            Some(now - time::Duration::seconds(40))
        )
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn restore_execution_interrupted_ten_minutes_ago_backdates_only_generation_two() -> TestResult
{
    let db = pg_test_db().await?;
    let sandbox_id = with_two_executions(&db.pool).await?;
    let before = executions(&db.pool, sandbox_id).await?;
    let first_only = seed_sandbox(&db.pool, SandboxSeed::default()).await?;
    seed_execution(&db.pool, first_only, ExecutionSeed::default()).await?;

    aged::restore_execution_interrupted_ten_minutes_ago(&db.pool, sandbox_id).await?;
    assert_eq!(
        error_kind(aged::restore_execution_interrupted_ten_minutes_ago(&db.pool, first_only).await),
        Some(DbErrorKind::NotFound)
    );

    let after = executions(&db.pool, sandbox_id).await?;
    assert_eq!(
        (after[0].created_at, after[0].updated_at),
        (before[0].created_at, before[0].updated_at)
    );
    assert_about(
        after[1].created_at,
        before[1].created_at - time::Duration::minutes(10),
    );
    assert_eq!(
        after[1].updated_at, after[1].created_at,
        "one statement's NOW()"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn direct_resident_since_inserts_a_resident_that_old() -> TestResult {
    let db = pg_test_db().await?;
    let (sandbox_id, node) = (SandboxId::new(), pplx_space_accounts::NodeId::new());
    let age = std::time::Duration::from_secs(48 * 60 * 60);

    aged::direct_resident_since(&db.pool, sandbox_id, node, "restoring", age).await?;

    let row = get(&db.pool, sandbox_id).await?.ok_or("missing")?;
    assert_eq!(row.managed_by, SubstrateKind::Space);
    assert_eq!(
        (row.lifecycle.as_str(), row.placement.as_str()),
        ("restoring", "on_node")
    );
    assert_eq!((row.active_node_id, row.target_node_id), (Some(node), None));
    assert_eq!(
        (row.user_id.as_uuid(), row.org_id.as_uuid()),
        (
            pplx_space_db_test_fixtures::SEED_USER_ID,
            pplx_space_db_test_fixtures::SEED_ORG_ID
        )
    );
    assert_eq!(
        row.lifecycle_changed_at,
        row.created_at - time::Duration::hours(48)
    );
    assert_eq!(
        row.placement_changed_at,
        Some(row.created_at - time::Duration::hours(2))
    );
    Ok(())
}
