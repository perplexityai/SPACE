//! Plan-cost regression for [`lock_restore_claim`]'s two statements and
//! [`complete_owned_user_restore`]'s.
//!
//! Which rows they lock or move is covered by [`super::tests`] and the
//! row-lock and runtime-upgrade guard tests; this covers how many rows they
//! read when many rows are `restoring` but the table's statistics say almost
//! none are, as after an `ANALYZE` that ran between restore waves. A guard
//! spelled `lifecycle = 'restoring'` lets the planner scan
//! `idx_sandboxes_lifecycle` for `restoring` and filter on `id`, which those
//! statistics price below the primary-key probe, so each call reads every
//! `restoring` row. Every shed restore in a herd reverts its claim under this
//! lock, and every admitted one completes, so that scan runs once per restore
//! while the herd keeps the `restoring` set large.
//!
//! [`restoring_guards_read_one_row_under_stale_statistics`] seeds
//! [`SUSPENDED`] `suspended` rows, analyzes them, then moves [`RESTORING`] rows
//! to `restoring` without analyzing again, at two sizes [`SCALE`] times apart.
//! Under both plan modes each statement may handle at most [`MAX_ROWS`] rows
//! ([`PlanNode::rows_handled`]), and the larger fixture may touch at most
//! [`MAX_BLOCK_GROWTH`] more buffers ([`PlanNode::blocks_touched`]): a
//! primary-key probe is independent of how many rows are `restoring`.
//!
//! [`lock_restore_claim`]: super::lock_restore_claim
//! [`complete_owned_user_restore`]: super::complete_owned_user_restore
//! [`PlanNode::rows_handled`]: pplx_space_db_test_fixtures::plan::PlanNode::rows_handled
//! [`PlanNode::blocks_touched`]: pplx_space_db_test_fixtures::plan::PlanNode::blocks_touched

use pplx_space_db_test_fixtures::plan::{PLAN_CACHE_MODES, PlanNode, explain_prepared};
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, try_pg_test_db};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

use super::{
    LOCK_RESTORE_CLAIM_ANY_TOKEN, LOCK_RESTORE_CLAIM_WITH_TOKEN,
    complete_owned_user_restore_statement,
};

/// `suspended` rows seeded and analyzed before any row is `restoring`.
const SUSPENDED: i32 = 2_000;

/// `restoring` rows of the smaller fixture, moved there after the `ANALYZE`.
const RESTORING: i32 = 150;

/// How many times more rows the larger fixture moves to `restoring`.
const SCALE: i32 = 8;

/// The rows a lock may handle: the locked row, read once by the scan and once
/// by `LockRows`, and the dispatch probe's. A plan that scans the `restoring`
/// rows handles [`RESTORING`] or more.
const MAX_ROWS: f64 = 8.0;

/// How many more buffers the larger fixture's lock may touch than the
/// smaller one's: a primary-key probe touches about the same pages whatever
/// the `restoring` count, while a lifecycle-index scan touches several times
/// more at [`SCALE`] times the `restoring` rows.
const MAX_BLOCK_GROWTH: f64 = 16.0;

#[tokio::test]
async fn restoring_guards_read_one_row_under_stale_statistics() -> TestResult {
    let Some(small) = try_pg_test_db().await? else {
        return Ok(());
    };
    let Some(large) = try_pg_test_db().await? else {
        return Ok(());
    };
    let small_target = seed(&small.pool, RESTORING).await?;
    let large_target = seed(&large.pool, RESTORING * SCALE).await?;

    // The seeded rows are Kubernetes-managed with no execution, so completing
    // one matches nothing and `EXPLAIN ANALYZE` leaves every fixture as seeded.
    let complete = complete_owned_user_restore_statement();
    for (label, statement, types, kubernetes) in [
        (
            "lock with token",
            LOCK_RESTORE_CLAIM_WITH_TOKEN,
            "uuid, uuid",
            false,
        ),
        (
            "lock any token",
            LOCK_RESTORE_CLAIM_ANY_TOKEN,
            "uuid",
            false,
        ),
        ("complete", complete.as_str(), "uuid, uuid, text", true),
    ] {
        for mode in PLAN_CACHE_MODES {
            let small_plan = explain(
                &small.pool,
                statement,
                types,
                small_target,
                kubernetes,
                mode,
            )
            .await?;
            let large_plan = explain(
                &large.pool,
                statement,
                types,
                large_target,
                kubernetes,
                mode,
            )
            .await?;
            for (size, plan) in [("small", &small_plan), ("large", &large_plan)] {
                assert!(
                    plan.rows_handled() <= MAX_ROWS,
                    "{label} ({mode}, {size}) handled {} rows:{}",
                    plan.rows_handled(),
                    plan.outline()
                );
            }
            assert!(
                large_plan.blocks_touched() <= small_plan.blocks_touched() + MAX_BLOCK_GROWTH,
                "{label} ({mode}) touched {} buffers at {} restoring rows \
                 and {} at {}:{}",
                small_plan.blocks_touched(),
                RESTORING,
                large_plan.blocks_touched(),
                RESTORING * SCALE,
                large_plan.outline()
            );
        }
    }
    Ok(())
}

/// Seed [`SUSPENDED`] `suspended` rows, analyze, then move `restoring` of them
/// to `restoring` with a lease token, leaving autovacuum off so the
/// statistics stay as the `ANALYZE` left them. Returns one `restoring` row's
/// id and token.
async fn seed(pool: &PgPool, restoring: i32) -> TestResult<(Uuid, Uuid)> {
    sqlx::query(sql!(
        "ALTER TABLE sandboxes SET (autovacuum_enabled = false, toast.autovacuum_enabled = false)"
    ))
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO sandboxes (id, user_id, org_id, managed_by, lifecycle, placement,
                                network_policy_generation, lifecycle_changed_at, placement_changed_at)
         SELECT gen_random_uuid(), $1, $2, 'k8s', 'suspended', 'unplaced', 1,
                NOW() - INTERVAL '2 hours', NOW() - INTERVAL '2 hours'
           FROM generate_series(1, $3)"
    ))
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(SUSPENDED)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "ANALYZE sandboxes, sandbox_runtime_upgrade_dispatches"
    ))
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET lifecycle = 'restoring',
                restore_lease_token = gen_random_uuid(),
                restore_lease_expires_at = NOW() + INTERVAL '5 minutes'
          WHERE id IN (SELECT id FROM sandboxes WHERE lifecycle = 'suspended' ORDER BY id LIMIT $1)"
    ))
    .bind(restoring)
    .execute(pool)
    .await?;
    let target: (Uuid, Uuid) = sqlx::query_as(sql!(
        "SELECT id, restore_lease_token
           FROM sandboxes
          WHERE lifecycle = 'restoring'
          ORDER BY id DESC
          LIMIT 1"
    ))
    .fetch_one(pool)
    .await?;
    Ok(target)
}

async fn explain(
    pool: &PgPool,
    statement: &str,
    types: &str,
    (id, token): (Uuid, Uuid),
    kubernetes: bool,
    mode: &str,
) -> TestResult<PlanNode> {
    let mut args = format!("'{id}'");
    if types.contains(',') {
        args.push_str(&format!(", '{token}'"));
    }
    if kubernetes {
        args.push_str(", 'k8s'");
    }
    explain_prepared(
        pool,
        &format!("PREPARE q({types}) AS {statement}"),
        &format!("EXECUTE q({args})"),
        mode,
    )
    .await
}
