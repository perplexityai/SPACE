//! Plan-cost regression for the capture-order evidence the ready-suspend
//! projection lock evaluates (`ready_suspend_projection::lock_candidates` in
//! the sandbox store): how much work each fragment does for one sandbox as its
//! full-snapshot history grows.
//!
//! Which captures the fragments choose is covered by
//! [`super::capture_order_equivalence_tests`]; this covers their cost, through
//! [`pplx_space_db_test_fixtures::plan`]. Three shapes made it quadratic in the
//! history: [`crate::capture_order`]'s `outranked` probed `capture_order` again
//! for every row `newest` tested; the newest-capture scans computed each
//! row's [`crate::capture_registered_at`], a correlated `MIN` over the
//! sandbox's backups, before any cheaper bound; and the `rank_later` /
//! `rank_prior` probes scanned every backup for each row without a
//! generation.
//!
//! [`capture_evidence_is_linear_in_the_history`] seeds one sandbox per
//! [`Cohort`] at [`SMALL_HISTORY`] and [`SCALE`] times as many full suspend
//! snapshots, and explains each of [`cases`] for the newest snapshot under
//! both plan modes: the lock's finalize eligibility and mixed-reader current
//! capture, and [`crate::no_newer_full_capture`], which reaches `outranked`
//! without them. The lock's `suspend_snapshot_is_current_capture` is not a
//! case: its tie scan runs only for a history with tied registrations, which
//! this fixture has none of. A plan linear in the history touches about [`SCALE`] times
//! the buffers in the larger fixture and handles about [`SCALE`] times the
//! per-row work; a quadratic one, toward [`SCALE`] squared. Both are bounded
//! by [`MAX_GROWTH`].

use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::plan::{PLAN_CACHE_MODES, PlanNode, explain_prepared};
use pplx_space_db_test_fixtures::{
    SEED_ORG_ID, SEED_USER_ID, insert_ready_worker_node, try_pg_test_db,
};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

use crate::{
    newest_suspend_capture_agreed, no_newer_full_capture, started_suspend_finalize_eligibility,
};

/// Full suspend snapshots in the smaller history: below PostgreSQL's
/// parallel-scan thresholds at both sizes, so `Actual Loops` counts repeated
/// probes rather than workers.
const SMALL_HISTORY: i32 = 100;

/// How many times longer the larger history is.
const SCALE: i32 = 8;

/// How many times more buffers, and per-row work, a fragment's plan may need
/// in the larger history: [`SCALE`] for a plan linear in the history, with
/// room for deeper indexes. A plan that probes the history per row needs 23 to
/// 38 times the buffers and 60 to 70 times the per-row work.
const MAX_GROWTH: f64 = 16.0;

/// A history shape: whether its backups record execution generations.
#[derive(Debug, Clone, Copy)]
enum Cohort {
    /// Every backup has a generation, so each rank is its own and `outranked`
    /// compares every row with the history's generations.
    Generations,
    /// No backup has a generation, so every rank falls to the `rank_later`
    /// probe for a later generation.
    NoGenerations,
}

impl Cohort {
    const ALL: [Self; 2] = [Self::Generations, Self::NoGenerations];

    fn has_generations(self) -> bool {
        matches!(self, Self::Generations)
    }
}

/// One capture-order fragment, over the newest snapshot `sn` of sandbox `s`.
struct Case {
    label: &'static str,
    fragment: String,
}

fn cases() -> Vec<Case> {
    vec![
        Case {
            label: "started_suspend_finalize_eligibility",
            fragment: started_suspend_finalize_eligibility("s").eligible,
        },
        Case {
            label: "newest_suspend_capture_agreed",
            fragment: newest_suspend_capture_agreed("s", true),
        },
        Case {
            label: "no_newer_full_capture",
            fragment: no_newer_full_capture("s", "sn"),
        },
    ]
}

/// What one plan measured.
struct Sample {
    blocks: f64,
    repeated_rows: f64,
    outline: String,
}

#[tokio::test(flavor = "current_thread")]
async fn capture_evidence_is_linear_in_the_history() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = NodeId::new();
    insert_ready_worker_node(pool, node).await?;

    let mut newest = Vec::new();
    for cohort in Cohort::ALL {
        let small = seed_history(pool, node, cohort, SMALL_HISTORY).await?;
        let large = seed_history(pool, node, cohort, SMALL_HISTORY * SCALE).await?;
        newest.push((cohort, small, large));
    }
    sqlx::query(sql!(
        "VACUUM (ANALYZE) sandboxes, snapshots, snapshot_storage_locations"
    ))
    .execute(pool)
    .await?;

    for case in cases() {
        for &(cohort, small, large) in &newest {
            for mode in PLAN_CACHE_MODES {
                let s = measure(pool, &case, small, mode).await?;
                let l = measure(pool, &case, large, mode).await?;
                let label = format!("{} ({cohort:?}, {mode})", case.label);
                assert!(s.blocks > 0.0, "{label}: empty plan:{}", s.outline);
                let block_growth = l.blocks / s.blocks;
                assert!(
                    block_growth <= MAX_GROWTH,
                    "{label}: {block_growth:.1} times the buffers in a {SCALE} times longer \
                     history ({} -> {}):{}",
                    s.blocks,
                    l.blocks,
                    l.outline
                );
                // A history without repeated probes may need none at either
                // size; only a nonzero per-row count can grow.
                let row_growth = l.repeated_rows / s.repeated_rows.max(f64::from(SMALL_HISTORY));
                assert!(
                    row_growth <= MAX_GROWTH,
                    "{label}: {row_growth:.1} times the per-row work in a {SCALE} times longer \
                     history ({} -> {}):{}",
                    s.repeated_rows,
                    l.repeated_rows,
                    l.outline
                );
            }
        }
    }
    Ok(())
}

async fn measure(pool: &PgPool, case: &Case, snapshot: Uuid, mode: &str) -> TestResult<Sample> {
    let prepare = format!(
        "PREPARE plan_under_test(uuid) AS \
         SELECT ({}) AS holds \
           FROM snapshots sn JOIN sandboxes s ON s.id = sn.sandbox_id \
          WHERE sn.id = $1",
        case.fragment
    );
    let execute = format!("EXECUTE plan_under_test('{snapshot}')");
    let plan: PlanNode = explain_prepared(pool, &prepare, &execute, mode).await?;
    Ok(Sample {
        blocks: plan.blocks_touched(),
        repeated_rows: plan.repeated_rows_handled(),
        outline: plan.outline(),
    })
}

/// One sandbox started on `node` with `history` ready full suspend snapshots,
/// a minute apart, each with its own artifact and a storage location, taken on
/// `node`. Its last lifecycle change falls just before the newest snapshot,
/// as after a resume and the suspend that followed it, so only the newest is
/// the current capture. Returns the newest snapshot.
async fn seed_history(
    pool: &PgPool,
    node: NodeId,
    cohort: Cohort,
    history: i32,
) -> TestResult<Uuid> {
    Ok(sqlx::query_scalar(sql!(
        "WITH sb AS (
             INSERT INTO sandboxes (id, user_id, org_id, lifecycle, placement, managed_by,
                                    active_node_id, target_node_id, placement_changed_at,
                                    lifecycle_changed_at, network_policy_generation)
             VALUES (space_uuid_v7(), $2, $3, 'started', 'unplaced', 'k8s', $1, $1,
                     TIMESTAMPTZ '2026-01-01 00:00:00+00',
                     TIMESTAMPTZ '2026-01-01 00:00:00+00' + ($5::FLOAT8 - 0.5) * INTERVAL '1 minute', 1)
             RETURNING id
         ),
         sn AS (
             INSERT INTO snapshots (id, sandbox_id, type, state, timestamp, generation,
                                    local_artifact_id, artifact_kind, artifact_origin,
                                    source_node_id, size_bytes)
             SELECT space_uuid_v7(), sb.id, 'full', 'ready',
                    TIMESTAMPTZ '2026-01-01 00:00:00+00' + i * INTERVAL '1 minute',
                    CASE WHEN $4 THEN i::BIGINT END, space_uuid_v7(), 'full', 'suspend', $1, i
               FROM sb CROSS JOIN generate_series(1, $5) AS i
             RETURNING id, size_bytes
         ),
         loc AS (
             INSERT INTO snapshot_storage_locations (id, snapshot_id, storage_connection_string)
             SELECT space_uuid_v7(), id, 's3://space-test/plan' FROM sn
         )
         SELECT id FROM sn WHERE size_bytes = $5"
    ))
    .bind(node)
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(cohort.has_generations())
    .bind(history)
    .fetch_one(pool)
    .await?)
}
