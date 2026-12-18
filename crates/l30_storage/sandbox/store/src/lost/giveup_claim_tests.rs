//! Plan regression for [`lock_unrecoverable_candidates`] on a node whose
//! pinned history is large and almost entirely durable.
//!
//! The cluster controller's drained-node terminator tests cover which rows the
//! give-up claims and flips, over a handful of sandboxes. They can't
//! see how the claim's durability check is planned, and that check now runs
//! over the node's whole pinned `suspended` history to find the few rows
//! without a durable copy.

use pplx_space_db_test_fixtures::try_pg_test_db;
use pplx_space_sql_locator::sql;
use sqlx::PgPool;
use uuid::Uuid;

use super::{LOCK_UNRECOVERABLE_CANDIDATES, lock_unrecoverable_candidates};
use crate::drain::{
    LOCK_FAILABLE_RESIDENTS_ON_GONE_NODE, PRELOCK_FAILABLE_RESIDENTS_ON_GONE_NODE,
    lock_failable_residents_on_gone_node,
};
use pplx_space_accounts::NodeId;
use pplx_space_node_model::SubstrateKind;

use pplx_space_test_env::TestResult;

/// Suspended rows pinned to the node, each with a durable backup: the node's
/// history, which the claim must leave out. The plan shape the test pins does
/// not depend on the history's size (see the test), so it need only be large
/// beside the one casualty.
const DURABLE_HISTORY: usize = 300;

/// Insert `count` suspended sandboxes pinned to `node`.
async fn insert_suspended_rows(pool: &PgPool, node: Uuid, count: usize) -> TestResult<Vec<Uuid>> {
    let ids: Vec<Uuid> = (0..count).map(|_| Uuid::now_v7()).collect();
    sqlx::query(sql!(
        "INSERT INTO sandboxes (
             id, user_id, org_id, lifecycle, placement, managed_by,
             target_node_id, placement_changed_at, network_policy_generation
         )
         SELECT
             id,
             '00000000-0000-0000-0000-000000000010',
             '00000000-0000-0000-0000-000000000001',
             'suspended', 'unplaced', 'k8s',
             $2, NOW() - INTERVAL '30 days', 1
           FROM UNNEST($1::uuid[]) AS t(id)"
    ))
    .bind(&ids)
    .bind(node)
    .execute(pool)
    .await?;
    Ok(ids)
}

/// Register a `ready` full snapshot and its storage location for every
/// sandbox in `sandbox_ids`, making each one durable.
async fn insert_ready_backups(pool: &PgPool, sandbox_ids: &[Uuid], node: Uuid) -> TestResult {
    sqlx::query(sql!(
        "WITH inserted AS (
             INSERT INTO snapshots (id, sandbox_id, type, state, source_node_id, timestamp)
             SELECT space_uuid_v7(), t.sandbox_id, 'full', 'ready', $2, NOW()
               FROM UNNEST($1::uuid[]) AS t(sandbox_id)
             RETURNING id
         )
         INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string)
         SELECT id, 's3://test-bucket/' || id FROM inserted"
    ))
    .bind(sandbox_ids)
    .bind(node)
    .execute(pool)
    .await?;
    Ok(())
}

/// Unpinned rows with unordered history stay out of give-up claims only when an
/// identity-carrying suspend capture can be pinned.
#[tokio::test(flavor = "current_thread")]
async fn the_claim_leaves_out_only_an_unordered_history_an_operator_can_pin() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (pool, node) = (&db.pool, Uuid::now_v7());
    let pinnable = insert_suspended_rows(pool, node, 1).await?;
    let unpinnable = insert_suspended_rows(pool, node, 1).await?;
    let both: Vec<Uuid> = pinnable.iter().chain(&unpinnable).copied().collect();
    insert_ready_backups(pool, &both, node).await?;
    let q1 = sql!(
        "UPDATE snapshots SET generation=5,timestamp=NOW()-INTERVAL '20m' WHERE sandbox_id=ANY($1)"
    );
    let q2 = sql!(
        "UPDATE snapshots SET local_artifact_id=space_uuid_v7(),artifact_kind='full',artifact_origin='suspend' WHERE sandbox_id=ANY($1)"
    );
    sqlx::query(q1).bind(&both).execute(pool).await?;
    sqlx::query(q2).bind(&pinnable).execute(pool).await?;
    insert_ready_backups(pool, &both, node).await?;
    let casualty = insert_suspended_rows(pool, node, 1).await?;
    let mut tx = pool.begin().await?;
    let rows = lock_unrecoverable_candidates(&mut *tx, NodeId::from_uuid(node)).await?;
    let mut claimed: Vec<Uuid> = rows.into_iter().map(|id| id.as_uuid()).collect();
    tx.rollback().await?;
    claimed.sort();
    let mut expected: Vec<Uuid> = unpinnable.iter().chain(&casualty).copied().collect();
    expected.sort();
    assert_eq!(claimed, expected);
    Ok(())
}

/// One `EXPLAIN (FORMAT JSON)` plan node, typed so a traversal that
/// misses the root array, the `Plan` wrapper or the `Plans` nesting isn't
/// expressible.
#[derive(Debug, serde::Deserialize)]
struct Explained {
    #[serde(rename = "Plan")]
    plan: PlanNode,
}

#[derive(Debug, serde::Deserialize)]
struct PlanNode {
    #[serde(rename = "Node Type")]
    node_type: String,
    #[serde(rename = "Relation Name")]
    relation: Option<String>,
    #[serde(rename = "Plans", default)]
    children: Vec<PlanNode>,
}

impl PlanNode {
    /// Every `snapshot_storage_locations` access in the plan sits inside a
    /// scalar subquery (`Result` node), and at least one exists.
    fn durability_probe_is_fenced(&self) -> bool {
        fn walk(node: &PlanNode, under_result: bool) -> (usize, bool) {
            let now_under = under_result || node.node_type == "Result";
            let is_loc = node.relation.as_deref() == Some("snapshot_storage_locations");
            let indexed = !now_under
                || !matches!(
                    node.relation.as_deref(),
                    Some("snapshots" | "snapshot_storage_locations")
                )
                || node.node_type != "Seq Scan";
            let (mut total, mut all_ok) = (usize::from(is_loc), (!is_loc || now_under) && indexed);
            for child in &node.children {
                let (ct, cok) = walk(child, now_under);
                total += ct;
                all_ok &= cok;
            }
            (total, all_ok)
        }
        let (total, all_ok) = walk(self, false);
        total > 0 && all_ok
    }
}

/// The claim's durability check stays inside a scalar subquery on a node with
/// hundreds of durable pinned rows and one casualty, and the claim still
/// returns exactly that casualty.
///
/// The assertion is structural rather than a timing or a cost, because the
/// failure it guards against is a plan choice: a bare `NOT EXISTS` can be
/// pulled up into a hash or merge anti-join over the whole `snapshots` ⋈
/// `snapshot_storage_locations` product, and routine autoanalyze can move the
/// planner onto that plan. A scalar subquery always plans as a `Result` node, at
/// a few hundred rows or at millions. Remove the `(SELECT …)` wrapper and the
/// durability join moves out from under it.
#[tokio::test(flavor = "current_thread")]
async fn the_claim_keeps_its_durability_check_fenced() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = Uuid::now_v7();
    let history = insert_suspended_rows(pool, node, DURABLE_HISTORY).await?;
    insert_ready_backups(pool, &history, node).await?;
    let casualty = insert_suspended_rows(pool, node, 1).await?;
    sqlx::query(sql!(
        "ANALYZE sandboxes, snapshots, snapshot_storage_locations"
    ))
    .execute(pool)
    .await?;

    let mut tx = pool.begin().await?;
    let claimed: Vec<Uuid> = lock_unrecoverable_candidates(&mut *tx, NodeId::from_uuid(node))
        .await?
        .into_iter()
        .map(|id| id.as_uuid())
        .collect();
    tx.rollback().await?;
    assert_eq!(
        claimed, casualty,
        "the claim must return exactly the node's one row without a durable copy; \
         {DURABLE_HISTORY} rows of durable history must not leak into it"
    );

    // Not `ANALYZE`: only the plan's shape is read, and the claim already ran
    // above.
    let statement = format!(
        "EXPLAIN (FORMAT JSON) {}",
        LOCK_UNRECOVERABLE_CANDIDATES.as_str()
    );
    let raw: serde_json::Value = sqlx::query_scalar(sqlx::AssertSqlSafe(sql!(statement.as_str())))
        .bind(node)
        .fetch_one(pool)
        .await?;
    let mut explained: Vec<Explained> = serde_json::from_value(raw)?;
    let plan = explained.pop().ok_or("EXPLAIN returned no plan")?.plan;
    assert!(
        plan.durability_probe_is_fenced(),
        "the claim's durability check must be planned inside a scalar subquery (a \
         `Result` node above the `snapshot_storage_locations` access), not as a join \
         the planner is free to re-cost into a hash or merge anti-join; plan was {plan:?}"
    );

    let res_node = Uuid::now_v7();
    let _ = seed_stopped(pool, res_node, DURABLE_HISTORY, true).await?;
    let res_casualty = seed_stopped(pool, res_node, 1, false).await?;
    let q_an = sql!("ANALYZE sandboxes, snapshots, snapshot_storage_locations");
    sqlx::query(q_an).execute(pool).await?;

    let res_lcs = ["stopped"];
    let mut tx = pool.begin().await?;
    let rows =
        lock_failable_residents_on_gone_node(&mut *tx, NodeId::from_uuid(res_node), &res_lcs)
            .await?;
    let claimed: Vec<Uuid> = rows.into_iter().map(|id| id.as_uuid()).collect();
    tx.rollback().await?;
    assert_eq!(claimed, res_casualty);

    let prelock_stmt = format!(
        "EXPLAIN (FORMAT JSON) {}",
        *PRELOCK_FAILABLE_RESIDENTS_ON_GONE_NODE
    );
    let prelock_raw: serde_json::Value =
        sqlx::query_scalar(sqlx::AssertSqlSafe(sql!(&*prelock_stmt)))
            .bind(res_node)
            .bind(&res_lcs[..])
            .bind(SubstrateKind::Kubernetes)
            .fetch_one(pool)
            .await?;
    let mut prelock_exp: Vec<Explained> = serde_json::from_value(prelock_raw)?;
    assert!(prelock_exp.pop().unwrap().plan.durability_probe_is_fenced());

    let res_stmt = format!(
        "EXPLAIN (FORMAT JSON) {}",
        *LOCK_FAILABLE_RESIDENTS_ON_GONE_NODE
    );
    let res_raw: serde_json::Value = sqlx::query_scalar(sqlx::AssertSqlSafe(sql!(&*res_stmt)))
        .bind(res_node)
        .bind(&res_lcs[..])
        .bind(SubstrateKind::Kubernetes)
        .bind(&res_casualty)
        .fetch_one(pool)
        .await?;
    let mut res_exp: Vec<Explained> = serde_json::from_value(res_raw)?;
    assert!(res_exp.pop().unwrap().plan.durability_probe_is_fenced());
    Ok(())
}

async fn seed_stopped(pool: &PgPool, node: Uuid, n: usize, durable: bool) -> TestResult<Vec<Uuid>> {
    let sbx_ids: Vec<Uuid> = (0..n).map(|_| Uuid::now_v7()).collect();
    let art_ids: Vec<Uuid> = (0..n).map(|_| Uuid::now_v7()).collect();
    sqlx::query(sql!(
        "WITH s AS (INSERT INTO sandboxes (id, user_id, org_id, lifecycle, placement, managed_by, active_node_id, target_node_id, evacuation_restore_target, current_local_artifact_id, current_local_artifact_kind, current_local_artifact_origin, network_policy_generation) SELECT t.s, '00000000-0000-0000-0000-000000000010', '00000000-0000-0000-0000-000000000001', 'stopped', 'on_node', $3, $4, $4, 'stopped', t.a, 'disk', 'stop', 1 FROM UNNEST($1::uuid[], $2::uuid[]) AS t(s, a)), ins AS (INSERT INTO snapshots (id, sandbox_id, type, state, source_node_id, local_artifact_id, artifact_kind, artifact_origin, timestamp) SELECT space_uuid_v7(), t.s, 'disk', 'ready', $4, t.a, 'disk', 'stop', NOW() FROM UNNEST($1::uuid[], $2::uuid[]) AS t(s, a) WHERE $5 RETURNING id) INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string) SELECT id, 's3://test-bucket/' || id FROM ins"
    ))
    .bind(&sbx_ids).bind(&art_ids).bind(SubstrateKind::Kubernetes).bind(node).bind(durable)
    .execute(pool).await?;
    Ok(sbx_ids)
}
