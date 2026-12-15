//! Each [`crate::aged`] scenario moves exactly the timestamp it names, on
//! exactly the rows it names, read back through `pplx-space-sandbox-store`.

use std::time::Duration;

use pplx_space_db_test_fixtures::pg_test_db;
use pplx_space_node_model::SubstrateKind;
use pplx_space_postgres_pool::DbErrorKind;
use pplx_space_sandbox_model::{SandboxActivationAttemptId, SandboxId, SandboxLifecycle};
use pplx_space_sandbox_store::k8s_executions::{self, activation_fence};
use pplx_space_sandbox_store::{
    SandboxRecord, debug_reads, get, restore_dispatch_fence, restore_lease,
};
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

use super::{CLOCK_SLACK, assert_not_found};
use crate::{DbTime, ExecutionSeed, SandboxSeed, aged, seed_execution, seed_sandbox};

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
    with_executions(pool, &[(1, false), (2, true)]).await
}

/// A Kubernetes sandbox with an execution at each `(generation, active)`.
async fn with_executions(pool: &PgPool, generations: &[(i64, bool)]) -> TestResult<SandboxId> {
    let sandbox_id = seed_sandbox(
        pool,
        SandboxSeed {
            managed_by: SubstrateKind::Kubernetes,
            lifecycle: SandboxLifecycle::Started.into(),
            ..SandboxSeed::default()
        },
    )
    .await?;
    for &(generation, active) in generations {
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

#[tokio::test(flavor = "current_thread")]
async fn insert_suspended_pins_keeps_each_artifact_and_backdates_placement() -> TestResult {
    let db = pg_test_db().await?;
    let node = pplx_space_accounts::NodeId::new();
    let pins = [
        (SandboxId::new(), Uuid::now_v7()),
        (SandboxId::new(), Uuid::now_v7()),
    ];

    aged::insert_suspended_pins(&db.pool, node, &pins).await?;

    for (id, artifact) in pins {
        let row = record(&db.pool, id).await?;
        assert_eq!(row.managed_by, SubstrateKind::Kubernetes);
        assert_eq!(row.lifecycle, "suspended");
        assert_eq!(row.placement, "unplaced");
        assert_eq!((row.active_node_id, row.target_node_id), (None, Some(node)));
        assert_eq!(
            row.created_at - placement_changed_at(&row)?,
            time::Duration::hours(1)
        );
        assert_eq!(
            row.current_local_artifact_id.map(|id| id.as_uuid()),
            Some(artifact)
        );
        assert_eq!(row.current_local_artifact_kind.as_deref(), Some("full"));
        assert_eq!(
            row.current_local_artifact_origin.as_deref(),
            Some("suspend")
        );
    }
    Ok(())
}

/// A row written by one statement, every clock at its `NOW()`, which
/// `created_at` keeps as the reference the scenarios move the others from.
async fn fresh_row(pool: &PgPool) -> TestResult<(SandboxId, SandboxRecord)> {
    let sandbox_id = seed_sandbox(
        pool,
        SandboxSeed {
            placement_changed_at: Some(DbTime::Now),
            ..SandboxSeed::default()
        },
    )
    .await?;
    Ok((sandbox_id, get(pool, sandbox_id).await?.ok_or("missing")?))
}

async fn record(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<SandboxRecord> {
    Ok(get(pool, sandbox_id).await?.ok_or("missing")?)
}

fn placement_changed_at(row: &SandboxRecord) -> TestResult<time::OffsetDateTime> {
    Ok(row.placement_changed_at.ok_or("no placement clock")?)
}

#[tokio::test(flavor = "current_thread")]
async fn lifecycle_changed_ago_moves_only_the_lifecycle_clock() -> TestResult {
    let db = pg_test_db().await?;
    let (id, before) = fresh_row(&db.pool).await?;

    aged::lifecycle_changed_ago(&db.pool, id, Duration::from_secs(7200)).await?;
    assert_not_found(
        aged::lifecycle_changed_ago(&db.pool, SandboxId::new(), Duration::from_secs(1)).await,
    );

    let after = record(&db.pool, id).await?;
    assert_about(
        after.lifecycle_changed_at,
        before.created_at - time::Duration::hours(2),
    );
    assert_eq!(after.placement_changed_at, before.placement_changed_at);
    assert_eq!(after.lifecycle, before.lifecycle);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn lifecycle_changed_ago_with_lease_lapsed_an_hour_ago_keeps_the_token() -> TestResult {
    let db = pg_test_db().await?;
    let (id, token) = claimed_restore(&db.pool).await?;
    let before = record(&db.pool, id).await?;

    aged::lifecycle_changed_ago_with_lease_lapsed_an_hour_ago(
        &db.pool,
        id,
        Duration::from_secs(600),
    )
    .await?;
    assert_not_found(
        aged::lifecycle_changed_ago_with_lease_lapsed_an_hour_ago(
            &db.pool,
            SandboxId::new(),
            Duration::from_secs(1),
        )
        .await,
    );

    let after = record(&db.pool, id).await?;
    assert_eq!(after.restore_lease_token, Some(token));
    let expires = after.restore_lease_expires_at.ok_or("no lease")?;
    // One statement's `NOW()`: the expiry is 50 minutes before the change.
    assert_eq!(
        after.lifecycle_changed_at - expires,
        time::Duration::minutes(50)
    );
    assert_about(
        after.lifecycle_changed_at,
        before.lifecycle_changed_at - time::Duration::minutes(10),
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn settled_with_lease_lapsed_an_hour_ago_ages_the_clocks_and_only_a_held_lease() -> TestResult
{
    let db = pg_test_db().await?;
    let (leased, token) = claimed_restore(&db.pool).await?;
    let (unleased, _) = fresh_row(&db.pool).await?;

    for id in [leased, unleased] {
        aged::settled_with_lease_lapsed_an_hour_ago(&db.pool, id, Duration::from_secs(1800))
            .await?;
    }
    assert_not_found(
        aged::settled_with_lease_lapsed_an_hour_ago(
            &db.pool,
            SandboxId::new(),
            Duration::from_secs(1),
        )
        .await,
    );

    let leased = record(&db.pool, leased).await?;
    assert_eq!(leased.restore_lease_token, Some(token));
    assert_eq!(
        leased.lifecycle_changed_at - placement_changed_at(&leased)?,
        time::Duration::hours(1)
    );
    assert_eq!(
        leased.lifecycle_changed_at - leased.restore_lease_expires_at.ok_or("no lease")?,
        time::Duration::minutes(30)
    );
    let unleased = record(&db.pool, unleased).await?;
    assert_about(
        unleased.lifecycle_changed_at,
        unleased.created_at - time::Duration::minutes(30),
    );
    assert_eq!(unleased.restore_lease_expires_at, None);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn lifecycle_and_placement_changed_ago_moves_both_clocks_together() -> TestResult {
    let db = pg_test_db().await?;
    let (id, before) = fresh_row(&db.pool).await?;

    aged::lifecycle_and_placement_changed_ago(&db.pool, id, Duration::from_secs(900)).await?;
    assert_not_found(
        aged::lifecycle_and_placement_changed_ago(
            &db.pool,
            SandboxId::new(),
            Duration::from_secs(1),
        )
        .await,
    );

    let after = record(&db.pool, id).await?;
    assert_eq!(placement_changed_at(&after)?, after.lifecycle_changed_at);
    assert_about(
        after.lifecycle_changed_at,
        before.created_at - time::Duration::minutes(15),
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn lifecycle_and_placement_changed_ago_or_kept_moves_only_the_given_clocks() -> TestResult {
    let db = pg_test_db().await?;
    let (lifecycle_only, before) = fresh_row(&db.pool).await?;
    let (placement_only, _) = fresh_row(&db.pool).await?;

    aged::lifecycle_and_placement_changed_ago_or_kept(
        &db.pool,
        lifecycle_only,
        Some(Duration::from_secs(4000)),
        None,
    )
    .await?;
    aged::lifecycle_and_placement_changed_ago_or_kept(
        &db.pool,
        placement_only,
        None,
        Some(Duration::from_secs(6000)),
    )
    .await?;
    assert_not_found(
        aged::lifecycle_and_placement_changed_ago_or_kept(&db.pool, SandboxId::new(), None, None)
            .await,
    );

    let lifecycle_only = record(&db.pool, lifecycle_only).await?;
    assert_about(
        lifecycle_only.lifecycle_changed_at,
        before.created_at - time::Duration::seconds(4000),
    );
    assert_eq!(
        placement_changed_at(&lifecycle_only)?,
        lifecycle_only.created_at
    );
    let placement_only = record(&db.pool, placement_only).await?;
    assert_eq!(
        placement_only.lifecycle_changed_at,
        placement_only.created_at
    );
    assert_about(
        placement_changed_at(&placement_only)?,
        before.created_at - time::Duration::seconds(6000),
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn fixed_lifecycle_ages_each_move_only_the_lifecycle_clock() -> TestResult {
    let db = pg_test_db().await?;
    let cases = [
        ("10 seconds", time::Duration::seconds(10)),
        ("2 minutes", time::Duration::minutes(2)),
        ("600 seconds", time::Duration::seconds(600)),
        ("a minute", time::Duration::minutes(1)),
        ("3 weeks", time::Duration::weeks(3)),
    ];
    for (case, age) in cases {
        let (id, before) = fresh_row(&db.pool).await?;
        let missing = SandboxId::new();
        let (written, absent) = match case {
            "10 seconds" => (
                aged::lifecycle_changed_10_seconds_ago(&db.pool, id).await,
                aged::lifecycle_changed_10_seconds_ago(&db.pool, missing).await,
            ),
            "2 minutes" => (
                aged::lifecycle_changed_two_minutes_ago(&db.pool, id).await,
                aged::lifecycle_changed_two_minutes_ago(&db.pool, missing).await,
            ),
            "600 seconds" => (
                aged::lifecycle_changed_600_seconds_ago(&db.pool, id).await,
                aged::lifecycle_changed_600_seconds_ago(&db.pool, missing).await,
            ),
            "a minute" => (
                aged::lifecycle_changed_a_minute_ago(&db.pool, id).await,
                aged::lifecycle_changed_a_minute_ago(&db.pool, missing).await,
            ),
            _ => (
                aged::lifecycle_changed_three_weeks_ago(&db.pool, id).await,
                aged::lifecycle_changed_three_weeks_ago(&db.pool, missing).await,
            ),
        };
        written?;
        assert_not_found(absent);
        let after = record(&db.pool, id).await?;
        if case != "3 weeks" {
            assert_eq!(after.lifecycle_changed_at, after.updated_at - age, "{case}");
        }
        assert_about(after.lifecycle_changed_at, before.created_at - age);
        assert_eq!(
            after.placement_changed_at, before.placement_changed_at,
            "{case}"
        );
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn restore_lease_ages_move_only_the_expiry() -> TestResult {
    let db = pg_test_db().await?;
    let (ended, token) = claimed_restore(&db.pool).await?;
    let (lapsed, lapsed_token) = claimed_restore(&db.pool).await?;
    let before = record(&db.pool, ended).await?;

    aged::restore_lease_ended_ago(&db.pool, ended, Duration::from_secs(90)).await?;
    aged::restore_lease_lapsed_an_hour_ago(&db.pool, lapsed).await?;
    assert_not_found(
        aged::restore_lease_ended_ago(&db.pool, SandboxId::new(), Duration::from_secs(1)).await,
    );
    assert_not_found(aged::restore_lease_lapsed_an_hour_ago(&db.pool, SandboxId::new()).await);

    let ended = record(&db.pool, ended).await?;
    assert_eq!(ended.restore_lease_token, Some(token));
    assert_eq!(ended.lifecycle_changed_at, before.lifecycle_changed_at);
    assert_about(
        ended.restore_lease_expires_at.ok_or("no lease")?,
        before.lifecycle_changed_at - time::Duration::seconds(90),
    );
    let lapsed = record(&db.pool, lapsed).await?;
    assert_eq!(lapsed.restore_lease_token, Some(lapsed_token));
    assert_about(
        lapsed.restore_lease_expires_at.ok_or("no lease")?,
        lapsed.lifecycle_changed_at - time::Duration::hours(1),
    );
    assert_eq!(
        ended.restore_lease_expires_at,
        Some(ended.updated_at - time::Duration::seconds(90))
    );
    assert_eq!(
        lapsed.restore_lease_expires_at,
        Some(lapsed.updated_at - time::Duration::hours(1))
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn placement_ages_move_only_the_placement_clock() -> TestResult {
    let db = pg_test_db().await?;
    let cases = [
        ("whole seconds", time::Duration::seconds(5400)),
        ("settled", time::Duration::milliseconds(90_500)),
        ("interval", time::Duration::seconds(960)),
        ("an hour", time::Duration::hours(1)),
        ("four hours", time::Duration::hours(4)),
    ];
    for (case, age) in cases {
        let (id, before) = fresh_row(&db.pool).await?;
        let missing = SandboxId::new();
        let (written, absent) = match case {
            "whole seconds" => (
                aged::placement_changed_ago(&db.pool, id, Duration::from_secs(5400)).await,
                aged::placement_changed_ago(&db.pool, missing, Duration::from_secs(1)).await,
            ),
            "settled" => (
                aged::placement_settled_for(&db.pool, id, Duration::from_millis(90_500)).await,
                aged::placement_settled_for(&db.pool, missing, Duration::from_secs(1)).await,
            ),
            "interval" => (
                aged::placement_changed_interval_ago(&db.pool, id, Duration::from_secs(960)).await,
                aged::placement_changed_interval_ago(&db.pool, missing, Duration::from_secs(1))
                    .await,
            ),
            "an hour" => (
                aged::placement_changed_an_hour_ago(&db.pool, id).await,
                aged::placement_changed_an_hour_ago(&db.pool, missing).await,
            ),
            _ => (
                aged::placed_four_hours_ago(&db.pool, id).await,
                aged::placed_four_hours_ago(&db.pool, missing).await,
            ),
        };
        written?;
        assert_not_found(absent);
        let after = record(&db.pool, id).await?;
        assert_eq!(
            placement_changed_at(&after)?,
            after.updated_at - age,
            "{case}"
        );
        assert_about(placement_changed_at(&after)?, before.created_at - age);
        assert_eq!(
            after.lifecycle_changed_at, before.lifecycle_changed_at,
            "{case}"
        );
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn placed_and_changed_30_days_ago_moves_both_clocks() -> TestResult {
    let db = pg_test_db().await?;
    let (id, before) = fresh_row(&db.pool).await?;

    aged::placed_and_changed_30_days_ago(&db.pool, id).await?;
    assert_not_found(aged::placed_and_changed_30_days_ago(&db.pool, SandboxId::new()).await);

    let after = record(&db.pool, id).await?;
    assert_eq!(placement_changed_at(&after)?, after.lifecycle_changed_at);
    assert_about(
        after.lifecycle_changed_at,
        before.created_at - time::Duration::days(30),
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn placement_relative_to_lifecycle_change_keeps_the_lifecycle_clock() -> TestResult {
    let db = pg_test_db().await?;
    let (into, _) = fresh_row(&db.pool).await?;
    let (before_change, _) = fresh_row(&db.pool).await?;
    for id in [into, before_change] {
        aged::lifecycle_changed_ago(&db.pool, id, Duration::from_secs(600)).await?;
    }
    let into_before = record(&db.pool, into).await?;

    aged::placed_30_seconds_into_lifecycle(&db.pool, into).await?;
    aged::placed_an_hour_before_lifecycle_change(&db.pool, before_change).await?;
    assert_not_found(aged::placed_30_seconds_into_lifecycle(&db.pool, SandboxId::new()).await);
    assert_not_found(
        aged::placed_an_hour_before_lifecycle_change(&db.pool, SandboxId::new()).await,
    );

    let into = record(&db.pool, into).await?;
    assert_eq!(into.lifecycle_changed_at, into_before.lifecycle_changed_at);
    assert_eq!(
        placement_changed_at(&into)? - into.lifecycle_changed_at,
        time::Duration::seconds(30)
    );
    let before_change = record(&db.pool, before_change).await?;
    assert_eq!(
        before_change.lifecycle_changed_at - placement_changed_at(&before_change)?,
        time::Duration::hours(1)
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn last_updated_ago_backdates_updated_at_in_whole_minutes() -> TestResult {
    let db = pg_test_db().await?;
    // The fixture sets `updated_at` itself, so one transaction's `NOW()`
    // stamps the seed's `created_at` and the fixture's age alike.
    let mut tx = db.pool.begin().await?;
    let id = seed_sandbox(
        &mut *tx,
        SandboxSeed {
            placement_changed_at: Some(DbTime::Now),
            ..SandboxSeed::default()
        },
    )
    .await?;
    let before = get(&mut *tx, id).await?.ok_or("missing")?;

    aged::last_updated_ago(&mut *tx, id, Duration::from_secs(90 * 60 + 59)).await?;
    assert_not_found(
        aged::last_updated_ago(&mut *tx, SandboxId::new(), Duration::from_secs(60)).await,
    );

    let after = get(&mut *tx, id).await?.ok_or("missing")?;
    tx.commit().await?;
    assert_about(
        after.updated_at,
        before.created_at - time::Duration::minutes(90),
    );
    assert_eq!(after.lifecycle_changed_at, before.lifecycle_changed_at);
    assert_eq!(
        after.updated_at,
        after.created_at - time::Duration::minutes(90)
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn execution_written_an_hour_ago_inserts_the_execution_an_hour_old() -> TestResult {
    let db = pg_test_db().await?;
    let (id, sandbox) = fresh_row(&db.pool).await?;

    aged::execution_written_an_hour_ago(
        &db.pool,
        id,
        aged::HourOldExecution {
            generation: 3,
            pod_name: "space-sbx-fixture-g3",
            pod_uid: "fixture-uid-g3",
            state: "replaced",
            active: false,
        },
    )
    .await?;

    let rows = executions(&db.pool, id).await?;
    assert_eq!(rows.len(), 1, "{rows:#?}");
    let row = &rows[0];
    assert_eq!(row.generation, 3);
    assert_eq!(row.pod_name, "space-sbx-fixture-g3");
    assert_eq!(row.pod_namespace, "sandboxes");
    assert_eq!(
        row.pod_uid.as_ref().map(ToString::to_string).as_deref(),
        Some("fixture-uid-g3")
    );
    assert_eq!(row.state, "replaced");
    assert!(!row.active);
    assert_eq!(row.created_at, row.updated_at);
    assert_about(
        row.created_at,
        sandbox.created_at - time::Duration::hours(1),
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn execution_idle_ages_move_updated_at_on_the_rows_they_name() -> TestResult {
    let db = pg_test_db().await?;
    let every = with_two_executions(&db.pool).await?;
    let active = with_two_executions(&db.pool).await?;
    let second = with_two_executions(&db.pool).await?;
    let before = executions(&db.pool, every).await?;
    let idle = Duration::from_secs(1200);

    aged::executions_idle_for(&db.pool, every, idle).await?;
    aged::active_execution_idle_for(&db.pool, active, idle).await?;
    aged::second_generation_idle_for(&db.pool, second, idle).await?;
    for missing in [
        aged::executions_idle_for(&db.pool, SandboxId::new(), idle).await,
        aged::active_execution_idle_for(&db.pool, SandboxId::new(), idle).await,
        aged::second_generation_idle_for(&db.pool, SandboxId::new(), idle).await,
    ] {
        assert_not_found(missing);
    }

    let twenty_minutes = time::Duration::minutes(20);
    let every = executions(&db.pool, every).await?;
    for (after, before) in every.iter().zip(&before) {
        assert_about(after.updated_at, before.updated_at - twenty_minutes);
        assert_eq!(after.created_at, before.created_at);
    }
    // Generation 2 is the active one, so both move only it.
    for id in [active, second] {
        let rows = executions(&db.pool, id).await?;
        assert_about(rows[0].updated_at, before[0].updated_at);
        assert_about(rows[1].updated_at, before[1].updated_at - twenty_minutes);
    }
    // With generation 2 retired and generation 3 active, each names its own.
    let active = with_executions(&db.pool, &[(1, false), (2, false), (3, true)]).await?;
    let second = with_executions(&db.pool, &[(1, false), (2, false), (3, true)]).await?;
    let before = executions(&db.pool, active).await?;
    aged::active_execution_idle_for(&db.pool, active, idle).await?;
    aged::second_generation_idle_for(&db.pool, second, idle).await?;
    for (id, moved) in [(active, 3), (second, 2)] {
        for row in executions(&db.pool, id).await? {
            let was = before
                .iter()
                .find(|was| was.generation == row.generation)
                .ok_or("generation")?;
            if row.generation == moved {
                assert_about(row.updated_at, was.updated_at - twenty_minutes);
            } else {
                assert_about(row.updated_at, was.updated_at);
            }
        }
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn execution_created_ages_move_created_at_on_the_rows_they_name() -> TestResult {
    let db = pg_test_db().await?;
    let one = with_two_executions(&db.pool).await?;
    let with_idle = with_two_executions(&db.pool).await?;
    let every = with_two_executions(&db.pool).await?;
    let before = executions(&db.pool, one).await?;

    aged::execution_created_ago(&db.pool, one, 1, Duration::from_secs(3 * 3600)).await?;
    aged::execution_created_and_idle_for(&db.pool, with_idle, 2, Duration::from_secs(600)).await?;
    aged::executions_created_an_hour_ago(&db.pool, every).await?;
    assert_not_found(aged::execution_created_ago(&db.pool, one, 3, Duration::from_secs(1)).await);
    assert_not_found(
        aged::execution_created_and_idle_for(&db.pool, one, 3, Duration::from_secs(1)).await,
    );
    assert_not_found(aged::executions_created_an_hour_ago(&db.pool, SandboxId::new()).await);

    let one = executions(&db.pool, one).await?;
    assert_about(
        one[0].created_at,
        before[0].created_at - time::Duration::hours(3),
    );
    assert_eq!(one[0].updated_at, before[0].updated_at);
    assert_eq!(one[1].created_at, before[1].created_at);
    let with_idle = executions(&db.pool, with_idle).await?;
    assert_about(with_idle[0].created_at, before[0].created_at);
    assert_eq!(
        with_idle[1].updated_at - with_idle[1].created_at,
        time::Duration::minutes(1)
    );
    assert_about(
        with_idle[1].updated_at,
        before[1].updated_at - time::Duration::minutes(10),
    );
    for row in executions(&db.pool, every).await? {
        assert_about(
            row.created_at,
            before[0].created_at - time::Duration::hours(1),
        );
    }
    Ok(())
}

/// A `failed` Kubernetes sandbox whose active `creating` execution holds a
/// first activation leased for five minutes.
async fn failed_mid_activation(pool: &PgPool) -> TestResult<SandboxId> {
    let sandbox_id = seed_sandbox(
        pool,
        SandboxSeed {
            managed_by: SubstrateKind::Kubernetes,
            lifecycle: SandboxLifecycle::Failed.into(),
            ..SandboxSeed::default()
        },
    )
    .await?;
    seed_execution(pool, sandbox_id, ExecutionSeed::default()).await?;
    activation_fence::claim_attempt_initializing_route(
        &mut *pool.acquire().await?,
        sandbox_id,
        1,
        SandboxActivationAttemptId::new(),
        "started",
        300,
    )
    .await?
    .ok_or("the attempt claim lost")?;
    Ok(sandbox_id)
}

async fn abandoned(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<bool> {
    Ok(
        k8s_executions::first_activation(pool, sandbox_id, SubstrateKind::Kubernetes)
            .await?
            .ok_or("no failed row with an active execution")?
            .first_activation_abandoned,
    )
}

#[tokio::test(flavor = "current_thread")]
async fn activation_attempt_ages_run_out_the_active_lease() -> TestResult {
    let db = pg_test_db().await?;
    let ended = failed_mid_activation(&db.pool).await?;
    let lapsed = failed_mid_activation(&db.pool).await?;
    let idle = failed_mid_activation(&db.pool).await?;
    assert!(!abandoned(&db.pool, ended).await?, "the lease is live");
    let before = executions(&db.pool, idle).await?;

    aged::activation_attempt_ended_ago(&db.pool, ended, Duration::from_secs(30)).await?;
    aged::activation_attempt_lapsed_an_hour_ago(&db.pool, lapsed).await?;
    aged::activation_attempts_lapsed_and_idle_an_hour(&db.pool, idle).await?;
    assert_not_found(
        aged::activation_attempt_ended_ago(&db.pool, SandboxId::new(), Duration::from_secs(1))
            .await,
    );
    assert_not_found(aged::activation_attempt_lapsed_an_hour_ago(&db.pool, SandboxId::new()).await);
    assert_not_found(
        aged::activation_attempts_lapsed_and_idle_an_hour(&db.pool, SandboxId::new()).await,
    );

    for id in [ended, lapsed, idle] {
        assert!(abandoned(&db.pool, id).await?, "{id}");
    }
    let after = executions(&db.pool, idle).await?;
    assert_about(
        after[0].updated_at,
        before[0].updated_at - time::Duration::hours(1),
    );
    Ok(())
}

/// A user restore of a Kubernetes `restoring` row whose active execution at
/// generation 1 carries its owner's dispatch fence for a minute.
async fn fenced_restore(pool: &PgPool) -> TestResult<SandboxId> {
    let (sandbox_id, token) = claimed_restore(pool).await?;
    let pod_name = format!("fenced-{sandbox_id}-g1");
    k8s_executions::claim::insert_creating_claim(pool, sandbox_id, 1, &pod_name, "space")
        .await?
        .ok_or("the claim lost")?;
    let mut tx = pool.begin().await?;
    if !restore_dispatch_fence::fence_unsent_user_restore(&mut *tx, sandbox_id, token, 60).await? {
        return Err("the fence found no active execution".into());
    }
    tx.commit().await?;
    Ok(sandbox_id)
}

/// Whether a re-drive may take the owner's restore over, which it may only
/// once the fence has run out; the takeover is rolled back.
async fn fence_taken_over(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<bool> {
    let mut tx = pool.begin().await?;
    let taken = restore_dispatch_fence::take_over_unsent_user_restore(
        &mut *tx,
        sandbox_id,
        60,
        Uuid::now_v7(),
    )
    .await?
    .is_some();
    tx.rollback().await?;
    Ok(taken)
}

#[tokio::test(flavor = "current_thread")]
async fn restore_dispatch_fence_lapses_run_out_a_live_fence() -> TestResult {
    let db = pg_test_db().await?;
    let fenced = fenced_restore(&db.pool).await?;
    let any = fenced_restore(&db.pool).await?;
    assert!(
        !fence_taken_over(&db.pool, fenced).await?,
        "the fence is live"
    );
    let unfenced = with_two_executions(&db.pool).await?;

    aged::restore_dispatch_fence_lapsed(&db.pool, fenced).await?;
    aged::active_execution_fence_expiry_lapsed(&db.pool, any).await?;
    // Only a fenced active execution counts.
    assert_not_found(aged::restore_dispatch_fence_lapsed(&db.pool, unfenced).await);
    assert_not_found(aged::active_execution_fence_expiry_lapsed(&db.pool, SandboxId::new()).await);

    for id in [fenced, any] {
        assert!(fence_taken_over(&db.pool, id).await?, "{id}");
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn active_execution_ages_move_only_the_active_execution() -> TestResult {
    let db = pg_test_db().await?;
    let past_ttl = with_two_executions(&db.pool).await?;
    let inside_ttl = with_two_executions(&db.pool).await?;
    let written = with_two_executions(&db.pool).await?;
    let generation = with_two_executions(&db.pool).await?;
    let before = executions(&db.pool, past_ttl).await?;

    aged::active_execution_idle_past_ownership_ttl(&db.pool, past_ttl).await?;
    aged::active_execution_idle_290_seconds(&db.pool, inside_ttl).await?;
    aged::active_execution_last_written_ago(&db.pool, written, Duration::from_secs(1200)).await?;
    aged::execution_last_written_ago(&db.pool, generation, 2, Duration::from_secs(1800)).await?;
    let missing = SandboxId::new();
    assert_not_found(aged::active_execution_idle_past_ownership_ttl(&db.pool, missing).await);
    assert_not_found(aged::active_execution_idle_290_seconds(&db.pool, missing).await);
    assert_not_found(
        aged::active_execution_last_written_ago(&db.pool, missing, Duration::from_secs(1)).await,
    );
    // Generation 1 is retired, so it is not the active execution.
    assert_not_found(
        aged::execution_last_written_ago(&db.pool, generation, 1, Duration::from_secs(1)).await,
    );

    for (id, age) in [
        (past_ttl, time::Duration::seconds(301)),
        (inside_ttl, time::Duration::seconds(290)),
        (written, time::Duration::minutes(20)),
        (generation, time::Duration::minutes(30)),
    ] {
        let rows = executions(&db.pool, id).await?;
        assert_about(rows[0].updated_at, before[0].updated_at);
        assert_about(rows[1].updated_at, before[1].updated_at - age);
        assert_about(rows[1].created_at, before[1].created_at);
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn active_execution_last_updated_at_sets_the_instant() -> TestResult {
    let db = pg_test_db().await?;
    let sandbox_id = with_two_executions(&db.pool).await?;
    let before = executions(&db.pool, sandbox_id).await?;
    let at = time::OffsetDateTime::from_unix_timestamp(1_704_067_200)?;

    aged::active_execution_last_updated_at(&db.pool, sandbox_id, at).await?;
    assert_not_found(aged::active_execution_last_updated_at(&db.pool, SandboxId::new(), at).await);

    let after = executions(&db.pool, sandbox_id).await?;
    assert_eq!(after[1].updated_at, at);
    assert_eq!(after[0].updated_at, before[0].updated_at);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn execution_idle_six_minutes_with_activation_lapsed_moves_both_stamps() -> TestResult {
    let db = pg_test_db().await?;
    let sandbox_id = failed_mid_activation(&db.pool).await?;
    let before = executions(&db.pool, sandbox_id).await?;
    assert!(!abandoned(&db.pool, sandbox_id).await?, "the lease is live");

    aged::active_execution_idle_six_minutes_with_activation_lapsed(&db.pool, sandbox_id).await?;
    assert_not_found(
        aged::active_execution_idle_six_minutes_with_activation_lapsed(&db.pool, SandboxId::new())
            .await,
    );

    assert!(abandoned(&db.pool, sandbox_id).await?);
    let after = executions(&db.pool, sandbox_id).await?;
    assert_about(
        after[0].updated_at,
        before[0].updated_at - time::Duration::minutes(6),
    );
    assert_about(
        after[0]
            .activation_attempt_expires_at
            .ok_or("no activation lease")?,
        before[0].updated_at - time::Duration::seconds(1),
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn activation_lapses_a_second_ago_run_out_the_leases_they_name() -> TestResult {
    let db = pg_test_db().await?;
    let active = failed_mid_activation(&db.pool).await?;
    let generation = failed_mid_activation(&db.pool).await?;
    let every = failed_mid_activation(&db.pool).await?;
    let retired = seed_execution(
        &db.pool,
        every,
        ExecutionSeed {
            generation: 0,
            active: false,
            state: "replaced".to_owned(),
            ..ExecutionSeed::default()
        },
    )
    .await?;
    let before = executions(&db.pool, every).await?;

    aged::activation_attempt_lapsed_a_second_ago(&db.pool, active).await?;
    aged::execution_activation_lapsed_a_second_ago(&db.pool, generation, 1).await?;
    aged::activation_attempts_lapsed_a_second_ago(&db.pool, every).await?;
    let missing = SandboxId::new();
    assert_not_found(aged::activation_attempt_lapsed_a_second_ago(&db.pool, missing).await);
    assert_not_found(aged::execution_activation_lapsed_a_second_ago(&db.pool, generation, 2).await);
    assert_not_found(aged::activation_attempts_lapsed_a_second_ago(&db.pool, missing).await);

    for id in [active, generation, every] {
        assert!(abandoned(&db.pool, id).await?, "{id}");
    }
    // Every execution, the retired one too.
    let after = executions(&db.pool, every).await?;
    assert_eq!(after[0].id, retired);
    for row in &after {
        assert_about(
            row.activation_attempt_expires_at
                .ok_or("no activation lease")?,
            before[1].updated_at - time::Duration::seconds(1),
        );
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn executions_claimed_and_idle_ten_minutes_backdates_every_execution() -> TestResult {
    let db = pg_test_db().await?;
    let sandbox_id = with_two_executions(&db.pool).await?;
    let before = executions(&db.pool, sandbox_id).await?;

    aged::executions_claimed_and_idle_ten_minutes(&db.pool, sandbox_id).await?;
    assert_not_found(
        aged::executions_claimed_and_idle_ten_minutes(&db.pool, SandboxId::new()).await,
    );

    let ten_minutes = time::Duration::minutes(10);
    for (after, before) in executions(&db.pool, sandbox_id).await?.iter().zip(&before) {
        assert_about(after.created_at, before.created_at - ten_minutes);
        assert_about(after.updated_at, before.updated_at - ten_minutes);
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn executions_created_around_lifecycle_change_offsets_from_the_lifecycle_clock() -> TestResult
{
    let db = pg_test_db().await?;
    let before_change = with_two_executions(&db.pool).await?;
    let after_change = with_two_executions(&db.pool).await?;

    aged::executions_created_around_lifecycle_change(&db.pool, before_change, -1.0).await?;
    aged::executions_created_around_lifecycle_change(&db.pool, after_change, 1.5).await?;
    assert_not_found(
        aged::executions_created_around_lifecycle_change(&db.pool, SandboxId::new(), 1.0).await,
    );

    for (id, offset) in [
        (before_change, time::Duration::seconds(-1)),
        (after_change, time::Duration::milliseconds(1500)),
    ] {
        let changed_at = record(&db.pool, id).await?.lifecycle_changed_at;
        for row in executions(&db.pool, id).await? {
            assert_eq!(row.created_at, changed_at + offset);
        }
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn sandbox_clock_scenarios_move_only_their_columns() -> TestResult {
    let db = pg_test_db().await?;
    let (stopped, _) = fresh_row(&db.pool).await?;
    let (woke, _) = fresh_row(&db.pool).await?;
    let (half_hour, _) = fresh_row(&db.pool).await?;
    let (placed_at, before) = fresh_row(&db.pool).await?;
    let (backoff, _) = fresh_row(&db.pool).await?;
    // The drain's stopped evacuation marker, which keeps a backoff.
    crate::matrix::placed_an_hour_ago(
        &db.pool,
        backoff,
        pplx_space_accounts::NodeId::new(),
        pplx_space_accounts::NodeId::new(),
        true,
    )
    .await?;
    let at = time::OffsetDateTime::from_unix_timestamp(1_704_067_200)?;

    aged::stopped_a_minute_ago(&db.pool, stopped).await?;
    aged::wake_completed_ago(&db.pool, woke, Duration::from_millis(151_500)).await?;
    aged::placed_half_an_hour_before_lifecycle_change(&db.pool, half_hour).await?;
    aged::placement_changed_at(&db.pool, placed_at, at).await?;
    aged::restore_retry_backoff_lapsed(&db.pool, backoff).await?;
    let missing = SandboxId::new();
    assert_not_found(aged::stopped_a_minute_ago(&db.pool, missing).await);
    assert_not_found(aged::wake_completed_ago(&db.pool, missing, Duration::from_secs(1)).await);
    assert_not_found(aged::placed_half_an_hour_before_lifecycle_change(&db.pool, missing).await);
    assert_not_found(aged::placement_changed_at(&db.pool, missing, at).await);
    assert_not_found(aged::restore_retry_backoff_lapsed(&db.pool, missing).await);

    // Each statement's `NOW()` is the `updated_at` its trigger stamps.
    let row = record(&db.pool, stopped).await?;
    assert_eq!(
        row.lifecycle_changed_at,
        row.updated_at - time::Duration::minutes(1)
    );
    let row = record(&db.pool, woke).await?;
    assert_eq!(
        row.lifecycle_changed_at,
        row.updated_at - time::Duration::milliseconds(151_500)
    );
    let row = record(&db.pool, half_hour).await?;
    assert_eq!(
        placement_changed_at(&row)?,
        row.lifecycle_changed_at - time::Duration::minutes(30)
    );
    let row = record(&db.pool, placed_at).await?;
    assert_eq!(row.placement_changed_at, Some(at));
    assert_eq!(row.lifecycle_changed_at, before.lifecycle_changed_at);
    let row = record(&db.pool, backoff).await?;
    assert_eq!(
        row.next_restore_attempt_at,
        Some(row.updated_at - time::Duration::seconds(1))
    );
    assert_eq!(row.restore_attempt_count, 0);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn last_command_scenarios_move_only_the_command_clock() -> TestResult {
    let db = pg_test_db().await?;
    let an_hour_ago = started_row(&db.pool).await?;
    let ahead = started_row(&db.pool).await?;
    let now = record(&db.pool, ahead).await?.updated_at;

    aged::last_command_an_hour_ago(&db.pool, an_hour_ago).await?;
    aged::last_command_a_second_ahead(&db.pool, ahead).await?;
    assert_not_found(aged::last_command_an_hour_ago(&db.pool, SandboxId::new()).await);
    assert_not_found(aged::last_command_a_second_ahead(&db.pool, SandboxId::new()).await);

    for (id, offset) in [
        (an_hour_ago, -time::Duration::hours(1)),
        (ahead, time::Duration::seconds(1)),
    ] {
        let listed = pplx_space_sandbox_store::direct::sandbox_listing::by_id(&db.pool, id)
            .await?
            .ok_or("missing")?;
        assert_about(
            listed.last_command_at.ok_or("no last command")?,
            now + offset,
        );
        assert_eq!(listed.last_access_at, None);
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn restore_lease_takeovers_write_the_new_token_and_expiry() -> TestResult {
    let db = pg_test_db().await?;
    let (two_minutes, first) = claimed_restore(&db.pool).await?;
    let (running_out, _) = claimed_restore(&db.pool).await?;
    let (lapsed, _) = claimed_restore(&db.pool).await?;
    let before = record(&db.pool, running_out).await?;
    let (token, node) = (Uuid::now_v7(), pplx_space_accounts::NodeId::new());

    aged::restore_lease_taken_over_for_two_minutes(&db.pool, two_minutes, token).await?;
    aged::restore_lease_running_out_on_node(
        &db.pool,
        running_out,
        Duration::from_millis(250),
        token,
        node,
    )
    .await?;
    aged::restore_lease_lapsed_on_node(&db.pool, lapsed, node, token).await?;
    let missing = SandboxId::new();
    assert_not_found(
        aged::restore_lease_taken_over_for_two_minutes(&db.pool, missing, token).await,
    );
    assert_not_found(
        aged::restore_lease_running_out_on_node(&db.pool, missing, Duration::ZERO, token, node)
            .await,
    );
    assert_not_found(aged::restore_lease_lapsed_on_node(&db.pool, missing, node, token).await);

    let row = record(&db.pool, two_minutes).await?;
    assert_ne!(first, token);
    assert_eq!(row.restore_lease_token, Some(token));
    assert_eq!(
        row.restore_lease_expires_at,
        Some(row.updated_at + time::Duration::seconds(120))
    );
    assert_eq!(row.active_node_id, None);
    for (id, expiry) in [
        (running_out, time::Duration::milliseconds(250)),
        (lapsed, time::Duration::seconds(-1)),
    ] {
        let row = record(&db.pool, id).await?;
        assert_eq!(row.lifecycle, "restoring");
        assert_eq!(row.restore_lease_token, Some(token));
        assert_eq!(row.restore_lease_expires_at, Some(row.updated_at + expiry));
        assert_eq!(row.active_node_id, Some(node));
        assert_eq!(
            (row.placement.as_str(), row.placement_changed_at),
            (before.placement.as_str(), before.placement_changed_at)
        );
    }
    Ok(())
}
