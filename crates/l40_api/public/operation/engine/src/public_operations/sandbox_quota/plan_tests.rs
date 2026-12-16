//! Plan-cost regression for [`SANDBOXES_HELD`], which
//! `pplx-space-public-operation-store` runs; the plan helpers it reads rows
//! with are this crate's.
//!
//! The count's behaviour is covered in `tests`; this covers how much it
//! reads. A cached statement can switch to a generic plan, which knows no
//! org, so a plan has to stay cheap without knowing how big the org is. The
//! count's inputs are the org's sandbox rows and the org's in-flight
//! operations, and a plan linear in those reads each of them in a few nodes:
//! scanned, filtered, joined or hashed, and appended. What made the count
//! slow was work outside them:
//!
//! * comparing each in-flight create with each of the org's rows, which a
//!   generic plan of a text comparison does in a nested loop, so the work
//!   is their product;
//! * reading the org's retained operation history through
//!   `idx_public_operations_tenant_created`, a bitmap intersected with the
//!   in-flight state index;
//! * reading every in-flight operation in the cluster, every org's and of
//!   every kind, through the state index alone;
//! * scanning either table whole.
//!
//! [`the_count_reads_only_the_orgs_rows_and_in_flight_operations`]
//! bounds the rows every plan node handles, under both plan modes, by a few
//! passes over those inputs, and [`seed`] sizes the fixture so each of the
//! four costs above exceeds that bound on its own. It reads rows off the
//! plan through [`pplx_space_db_test_fixtures::plan`].
//!
//! An index scan can also discard entries inside the index, which no row
//! count sees. Without an index that leads with `org_id`, a plan can find
//! the org's rows through `sandboxes_id_org_id_key`, the `(id, org_id)`
//! key: it walks every entry in the cluster and keeps the org's, and
//! handles no more rows than through an org index. So the test also seeds
//! a larger cluster, the same as the first but with [`SCALE`] times the
//! small orgs, the added ones with sandboxes and nothing else, and bounds
//! how many more buffers each plan touches there
//! ([`PlanNode::blocks_touched`]) by [`MAX_GROWTH`]: a plan linear in the
//! org's rows touches about as many buffers in both clusters, and one that
//! walks the key touches the key's pages in each.

use pplx_space_accounts::{OrgId, UserId};
use pplx_space_db_test_fixtures::plan::{PLAN_CACHE_MODES, PlanNode, explain_prepared};
use pplx_space_db_test_fixtures::try_pg_test_db;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;

use pplx_space_public_operation_store::test_support::SANDBOXES_HELD;

/// How many plan nodes may handle each input row. The count's linear plans
/// handle an org row in its scan (the bitmap index entry and the heap row),
/// the append, and, when the anti-join hashes the org's rows, a second scan
/// and the hash; an in-flight operation in its index entry, its heap row,
/// the kind filter and the anti-join.
const PASSES: u64 = 6;

/// How many times the small orgs the larger cluster has. Only the first
/// [`SMALL_ORGS`] have operations: the key holds sandbox rows alone, so the
/// rest need nothing else. At 2 the key gains as few as 30 pages, and at 3
/// with half the small orgs' sandboxes as few as 36, under twice
/// [`MAX_GROWTH`].
const SCALE: i32 = 4;

/// How many more buffers a plan may touch in the larger cluster than in the
/// smaller, counted as [`PlanNode::blocks_touched`] counts them. The counted
/// org is seeded the same way in both, so the plans touch about as many
/// buffers in each. The custom plan touches 35 to 37; the generic plan 111 to
/// 115, most of them the index and heap pages of each in-flight create's
/// lookup by id. A plan that walks `sandboxes_id_org_id_key` for the org's
/// rows touches at least each page the key gains, which the test checks is
/// more than this.
const MAX_GROWTH: f64 = 20.0;

/// The small orgs filling the cluster, each with this many sandboxes, one
/// in-flight create, this many other in-flight operations and this much
/// retained history.
///
/// Both plan modes choose the same plans here as with every count but the
/// number of orgs five times larger, node for node, with and without
/// `idx_public_operations_org_state`. A smaller fixture has to keep them.
const SMALL_ORGS: i32 = 300;
const SMALL_ORG_SANDBOXES: i32 = 16;
const SMALL_ORG_BACKLOG: i32 = 12;
const SMALL_ORG_HISTORY: i32 = 4;

/// The org counted: live rows, `deleted` tombstones, in-flight creates of
/// which some already have their `creating` row, other in-flight
/// operations, and retained history.
const ORG_LIVE: i32 = 200;
const ORG_TOMBSTONES: i32 = 100;
const ORG_CREATES: i32 = 40;
const ORG_CREATES_WITH_ROWS: i32 = 10;
const ORG_BACKLOG: i32 = 20;
const ORG_HISTORY: i32 = 6_000;

struct Fixture {
    org_id: OrgId,
    user_id: UserId,
    /// Every row of the org's, live or not.
    org_rows: u64,
    /// The org's `queued` or `running` operations, of every kind.
    org_in_flight: u64,
    /// Every `queued` or `running` operation in the cluster.
    cluster_in_flight: u64,
}

/// The count's bound: [`PASSES`] over the org's rows and the org's
/// in-flight operations. Each slow plan the module docs list exceeds it on
/// [`seed`]'s fixture, which the test checks before it measures.
///
/// Asked about the org whose count was slow: big next to the others, with
/// many creates in flight, so a create compared with every row costs far
/// more than either alone, and with an operation history and a cluster
/// in-flight set each far longer than its own in-flight set.
///
/// It also bounds the buffers each plan touches as the cluster grows, by
/// [`MAX_GROWTH`]; the two clusters are seeded at once.
#[tokio::test(flavor = "current_thread")]
async fn the_count_reads_only_the_orgs_rows_and_in_flight_operations() -> TestResult {
    let (Some(small_db), Some(large_db)) = tokio::try_join!(try_pg_test_db(), try_pg_test_db())?
    else {
        return Ok(());
    };
    let version: String = sqlx::query_scalar(sql!("SELECT version()"))
        .fetch_one(&small_db.pool)
        .await?;
    let (datname, datcollate, datctype, datlocprovider, daticulocale): (
        String,
        String,
        String,
        String,
        String,
    ) = sqlx::query_as(sql!(
        "SELECT datname::text, datcollate::text, datctype::text, datlocprovider::text,
                COALESCE(daticulocale, '')::text
           FROM pg_database
          WHERE datname = current_database()"
    ))
    .fetch_one(&small_db.pool)
    .await?;
    eprintln!(
        "PLAN_PARITY | sandbox_quota | server | version={version} | datname={datname} | datcollate={datcollate} | datctype={datctype} | datlocprovider={datlocprovider} | daticulocale={daticulocale}"
    );
    let (small, large) = tokio::try_join!(
        measure(&small_db.pool, 0),
        measure(&large_db.pool, SMALL_ORGS * (SCALE - 1)),
    )?;
    let key_growth = large.key_pages - small.key_pages;
    assert!(
        key_growth > MAX_GROWTH,
        "fixture too small: `sandboxes_id_org_id_key` gains {key_growth} pages with {SCALE} \
         times the small orgs, within the bound of {MAX_GROWTH} more buffers"
    );
    for ((plan_cache_mode, small_blocks, small_outline), (_, large_blocks, outline)) in
        small.plans.iter().zip(&large.plans)
    {
        let growth = large_blocks - small_blocks;
        let pass = growth <= MAX_GROWTH;
        let small_one_line = small_outline.replace('\n', " ; ");
        let large_one_line = outline.replace('\n', " ; ");
        eprintln!(
            "PLAN_PARITY | sandbox_quota | mode={plan_cache_mode} | small_blocks={small_blocks:.1} | large_blocks={large_blocks:.1} | growth={growth:.1} | max_growth={MAX_GROWTH:.1} | pass={pass} | small_outline={small_one_line} | large_outline={large_one_line}"
        );
    }
    for ((plan_cache_mode, small_blocks, _), (_, large_blocks, outline)) in
        small.plans.iter().zip(&large.plans)
    {
        assert!(
            large_blocks - small_blocks <= MAX_GROWTH,
            "the count must touch no more than {MAX_GROWTH} more buffers with {SCALE} times the \
             small orgs ({plan_cache_mode}); it touched {small_blocks}, then {large_blocks}. \
             Rows handled by each node, per loop, in the larger cluster:{outline}",
        );
    }
    Err("PLAN_PARITY_PROBE (expected failure): see stderr for PLAN_PARITY lines".into())
}

/// One cluster's measurements: the pages of `sandboxes_id_org_id_key`, and
/// each plan mode's buffers touched and outline.
struct Measured {
    key_pages: f64,
    plans: Vec<(&'static str, f64, String)>,
}

/// Seeds a cluster with `extra_orgs` more small orgs than [`SMALL_ORGS`],
/// checks it is large enough for the row bound, and bounds the rows each
/// plan mode handles in it.
async fn measure(pool: &PgPool, extra_orgs: i32) -> TestResult<Measured> {
    let fixture = seed(pool, extra_orgs).await?;
    let bound = PASSES * (fixture.org_rows + fixture.org_in_flight);
    let creates_without_rows = u64::try_from(ORG_CREATES - ORG_CREATES_WITH_ROWS)?;
    let org_live = u64::try_from(ORG_LIVE + ORG_CREATES_WITH_ROWS)?;
    let sandboxes: i64 = sqlx::query_scalar(sql!("SELECT COUNT(*) FROM sandboxes"))
        .fetch_one(pool)
        .await?;
    for (cost, rows) in [
        (
            "each create compared with each row",
            creates_without_rows * org_live,
        ),
        ("the org's operation history", u64::try_from(ORG_HISTORY)?),
        (
            "every in-flight operation in the cluster",
            fixture.cluster_in_flight,
        ),
        ("a scan of `sandboxes`", u64::try_from(sandboxes)?),
    ] {
        assert!(
            rows > bound,
            "fixture too small: {cost} reads {rows} rows, within the bound of {bound} \
             ({extra_orgs} extra small orgs)"
        );
    }

    let key_pages: f64 = sqlx::query_scalar(sql!(
        "SELECT (pg_relation_size('sandboxes_id_org_id_key')
                 / current_setting('block_size')::BIGINT)::FLOAT8"
    ))
    .fetch_one(pool)
    .await?;
    let mut plans = Vec::new();
    for plan_cache_mode in PLAN_CACHE_MODES {
        let plan = explain_count(pool, &fixture, plan_cache_mode).await?;
        let handled = plan.rows_handled();
        let outline = plan.outline();
        assert!(
            handled <= bound as f64,
            "the count must handle no more rows than {PASSES} passes over the org's {} rows \
             and its {} in-flight operations ({bound}) ({plan_cache_mode}, {extra_orgs} extra \
             small orgs); it handled {handled}. Rows handled by each node, per loop:{outline}",
            fixture.org_rows,
            fixture.org_in_flight,
        );
        plans.push((plan_cache_mode, plan.blocks_touched(), outline));
    }
    Ok(Measured { key_pages, plans })
}

/// `EXPLAIN (ANALYZE, FORMAT JSON)` the count for the fixture's org under a
/// forced `plan_cache_mode`.
async fn explain_count(
    pool: &PgPool,
    fixture: &Fixture,
    plan_cache_mode: &str,
) -> TestResult<PlanNode> {
    let prepare = format!("PREPARE held(uuid, uuid, text, text, text) AS {SANDBOXES_HELD}");
    let execute = format!(
        "EXECUTE held('{}', '{}', '{}', '{}', '{}')",
        fixture.org_id,
        fixture.user_id,
        super::ApiProduct::Native.as_str(),
        pplx_space_public_api::OperationKind::CreateSandbox.as_str(),
        pplx_space_public_api::PUBLIC_SANDBOX_ID_PREFIX,
    );
    explain_prepared(pool, &prepare, &execute, plan_cache_mode).await
}

/// A cluster of [`SMALL_ORGS`] small orgs and the counted org, analyzed so
/// both plan modes see its statistics, and `extra_orgs` more small orgs
/// with their users and sandboxes only.
///
/// The sandbox and operation inserts run with `session_replication_role =
/// replica`, which turns off their foreign-key checks, most of the seed's
/// cost. Every org and user they reference is inserted first, and neither
/// table has an insert trigger that the setting would also skip.
async fn seed(pool: &PgPool, extra_orgs: i32) -> TestResult<Fixture> {
    let org_id = OrgId::new();
    let user_id = UserId::new();
    sqlx::query(sql!(
        "INSERT INTO organizations (id, name, slug)
         SELECT CASE WHEN g = 0 THEN $1 ELSE gen_random_uuid() END,
                prefix || g, prefix || g
           FROM generate_series(0, $2 + $3) g,
                LATERAL (SELECT CASE WHEN g <= $2 THEN 'plan-' ELSE 'extra-' END) AS p(prefix)"
    ))
    .bind(org_id)
    .bind(SMALL_ORGS)
    .bind(extra_orgs)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO users (id, email, password_hash, display_name, org_id, role)
         SELECT CASE WHEN o.id = $1 THEN $2 ELSE gen_random_uuid() END,
                o.slug || '@example.test', 'hash', 'Plan User', o.id, 'member'
           FROM organizations o
          WHERE o.slug LIKE 'plan-%' OR o.slug LIKE 'extra-%'"
    ))
    .bind(org_id)
    .bind(user_id)
    .execute(pool)
    .await?;
    let mut bulk = pool.begin().await?;
    sqlx::query(sql!("SET LOCAL session_replication_role = replica"))
        .execute(&mut *bulk)
        .await?;
    // Small orgs: sandboxes, and for all but the extra ones one in-flight
    // create each, a backlog of other in-flight operations, and short
    // histories.
    sqlx::query(sql!(
        "INSERT INTO sandboxes (id, user_id, org_id, managed_by, lifecycle, network_policy_generation)
         SELECT gen_random_uuid(), u.id, u.org_id, 'k8s', 'started', 1
           FROM users u, generate_series(1, $2)
          WHERE (u.email LIKE 'plan-%' OR u.email LIKE 'extra-%') AND u.org_id <> $1"
    ))
    .bind(org_id)
    .bind(SMALL_ORG_SANDBOXES)
    .execute(&mut *bulk)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO public_operations
             (operation_id, org_id, actor_user_id, kind, target_type, target_id, state)
         SELECT gen_random_uuid(), u.org_id, u.id, 'create_sandbox', 'sandbox',
                'sbx_' || gen_random_uuid()::text,
                CASE WHEN g = 0 THEN 'queued' ELSE 'succeeded' END
           FROM users u, generate_series(0, $2) g
          WHERE u.email LIKE 'plan-%' AND u.org_id <> $1
         UNION ALL
         SELECT gen_random_uuid(), u.org_id, u.id,
                (ARRAY['delete_sandbox', 'suspend_sandbox'])[1 + g % 2], 'sandbox',
                'sbx_' || gen_random_uuid()::text,
                CASE WHEN g % 2 = 0 THEN 'queued' ELSE 'running' END
           FROM users u, generate_series(1, $3) g
          WHERE u.email LIKE 'plan-%' AND u.org_id <> $1"
    ))
    .bind(org_id)
    .bind(SMALL_ORG_HISTORY)
    .bind(SMALL_ORG_BACKLOG)
    .execute(&mut *bulk)
    .await?;
    // The counted org: live rows and tombstones, the rows of the creates
    // past their insert, and those creates' operations.
    sqlx::query(sql!(
        "INSERT INTO sandboxes
             (id, name, user_id, org_id, managed_by, lifecycle, network_policy_generation)
         SELECT gen_random_uuid(), CASE WHEN g > $3 + $4 THEN 'in-flight' END, $2, $1, 'k8s',
                CASE WHEN g <= $3 THEN 'started'
                     WHEN g <= $3 + $4 THEN 'deleted'
                     ELSE 'creating' END,
                1
           FROM generate_series(1, $3 + $4 + $5) g"
    ))
    .bind(org_id)
    .bind(user_id)
    .bind(ORG_LIVE)
    .bind(ORG_TOMBSTONES)
    .bind(ORG_CREATES_WITH_ROWS)
    .execute(&mut *bulk)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO public_operations
             (operation_id, org_id, actor_user_id, kind, target_type, target_id, state)
         SELECT gen_random_uuid(), $1, $2, 'create_sandbox', 'sandbox',
                'sbx_' || id::text, 'running'
           FROM sandboxes
          WHERE org_id = $1 AND name = 'in-flight'
         UNION ALL
         SELECT gen_random_uuid(), $1, $2, 'create_sandbox', 'sandbox',
                'sbx_' || gen_random_uuid()::text, 'queued'
           FROM generate_series(1, $3 - $4)
         UNION ALL
         SELECT gen_random_uuid(), $1, $2,
                (ARRAY['delete_sandbox', 'suspend_sandbox'])[1 + g % 2],
                'sandbox', 'sbx_' || gen_random_uuid()::text, 'queued'
           FROM generate_series(1, $5) g
         UNION ALL
         SELECT gen_random_uuid(), $1, $2,
                (ARRAY['create_sandbox', 'delete_sandbox', 'suspend_sandbox'])[1 + g % 3],
                'sandbox', 'sbx_' || gen_random_uuid()::text, 'succeeded'
           FROM generate_series(1, $6) g"
    ))
    .bind(org_id)
    .bind(user_id)
    .bind(ORG_CREATES)
    .bind(ORG_CREATES_WITH_ROWS)
    .bind(ORG_BACKLOG)
    .bind(ORG_HISTORY)
    .execute(&mut *bulk)
    .await?;
    bulk.commit().await?;
    sqlx::query(sql!("ANALYZE sandboxes")).execute(pool).await?;
    sqlx::query(sql!("ANALYZE public_operations"))
        .execute(pool)
        .await?;
    let (org_in_flight, cluster_in_flight): (i64, i64) = sqlx::query_as(sql!(
        "SELECT COUNT(*) FILTER (WHERE org_id = $1), COUNT(*)
           FROM public_operations
          WHERE state IN ('queued', 'running')"
    ))
    .bind(org_id)
    .fetch_one(pool)
    .await?;
    Ok(Fixture {
        org_id,
        user_id,
        org_rows: u64::try_from(ORG_LIVE + ORG_TOMBSTONES + ORG_CREATES_WITH_ROWS)?,
        org_in_flight: u64::try_from(org_in_flight)?,
        cluster_in_flight: u64::try_from(cluster_in_flight)?,
    })
}
