//! The terminate's sandbox reads against Postgres: what still names a node.
//! The helpers here seed the rows the pin repair's tests read too.

use pplx_space_accounts::NodeId;
use pplx_space_node_model::SubstrateKind;
use pplx_space_sandbox_model::SandboxId;

use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, try_pg_test_db};
use pplx_space_sandbox_residency::node_unreferenced;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

use super::*;

/// The claim's ownership window the tests release under.
pub(super) const TTL_SECS: i64 = 600;
pub(super) const NODE_NAME: &str = "worker-drain-terminate.synthetic.internal";

pub(super) async fn insert_node(pool: &PgPool) -> TestResult<NodeId> {
    let node_id = NodeId::new();
    sqlx::query(sql!(
        "INSERT INTO nodes (id, address, role, managed_by)
         VALUES ($1, '10.0.0.6'::INET, 'worker', $2)"
    ))
    .bind(node_id)
    .bind(SubstrateKind::Kubernetes)
    .execute(pool)
    .await?;
    Ok(node_id)
}

/// A row placed an hour ago.
pub(super) async fn insert_sandbox(
    pool: &PgPool,
    lifecycle: &str,
    active: Option<NodeId>,
    target: Option<NodeId>,
) -> TestResult<SandboxId> {
    insert_sandbox_with_id(pool, SandboxId::new(), lifecycle, active, target).await
}

/// [`insert_sandbox`] under the given `id`, for tests that need rows in a
/// known id order.
pub(super) async fn insert_sandbox_with_id(
    pool: &PgPool,
    id: SandboxId,
    lifecycle: &str,
    active: Option<NodeId>,
    target: Option<NodeId>,
) -> TestResult<SandboxId> {
    sqlx::query(sql!(
        "INSERT INTO sandboxes
            (id, user_id, org_id, managed_by, lifecycle, placement,
             active_node_id, target_node_id, network_policy_generation,
             placement_changed_at, command_ready_pending)
         VALUES ($1, $2::UUID, $3::UUID, $4, $5,
                 CASE WHEN $6::UUID IS NULL THEN 'unplaced' ELSE 'on_node' END,
                 $6, $7, 1, NOW() - INTERVAL '1 hour', TRUE)"
    ))
    .bind(id)
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(SubstrateKind::Kubernetes)
    .bind(lifecycle)
    .bind(active)
    .bind(target)
    .execute(pool)
    .await?;
    Ok(id)
}

/// An active execution of the row on [`NODE_NAME`] in `state`, last updated
/// `age` ago.
pub(super) async fn insert_execution(
    pool: &PgPool,
    id: SandboxId,
    state: &str,
    age_secs: i64,
) -> TestResult<Uuid> {
    Ok(sqlx::query_scalar(sql!(
        "INSERT INTO sandbox_k8s_executions
            (sandbox_id, generation, pod_name, pod_namespace, k8s_node_name, state, active,
             updated_at)
         VALUES ($1, 1, $2, 'sandboxes', $3, $4, TRUE,
                 NOW() - make_interval(secs => $5::BIGINT))
         RETURNING id"
    ))
    .bind(id)
    .bind(format!("space-sbx-{}", id.as_uuid().simple()))
    .bind(NODE_NAME)
    .bind(state)
    .bind(age_secs)
    .fetch_one(pool)
    .await?)
}

/// `(lifecycle, placement, active_node_id, target_node_id)`.
pub(super) type Placement = (String, String, Option<NodeId>, Option<NodeId>);

pub(super) async fn placement(pool: &PgPool, id: SandboxId) -> TestResult<Placement> {
    Ok(sqlx::query_as(sql!(
        "SELECT lifecycle, placement, active_node_id, target_node_id
           FROM sandboxes WHERE id = $1"
    ))
    .bind(id)
    .fetch_one(pool)
    .await?)
}

pub(super) async fn execution_active(pool: &PgPool, execution_id: Uuid) -> TestResult<bool> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT active FROM sandbox_k8s_executions WHERE id = $1"
    ))
    .bind(execution_id)
    .fetch_one(pool)
    .await?)
}

/// What names a node is what the delete's guards read: a row outside
/// `failed` and `deleted` naming it active or target, and an active
/// execution on its name, whatever the row. The read and the SQL fragment
/// agree on each.
#[tokio::test(flavor = "current_thread")]
async fn node_references_and_the_fragment_read_the_same_guards() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let unreferenced = |node: NodeId| async move {
        let fragment = node_unreferenced("$1", "$2");
        let empty: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(sql!(
            format!("SELECT {fragment}").as_str()
        )))
        .bind(node)
        .bind(NODE_NAME)
        .fetch_one(pool)
        .await?;
        TestResult::Ok(empty)
    };
    for case in ["terminal", "active", "target", "execution"] {
        let node = insert_node(pool).await?;
        let mut expected = NodeReferences::default();
        match case {
            "terminal" => {
                insert_sandbox(pool, "failed", None, Some(node)).await?;
                insert_sandbox(pool, "deleted", Some(node), Some(node)).await?;
            }
            "active" => expected
                .active
                .push(insert_sandbox(pool, "quarantined", Some(node), None).await?),
            "target" => expected
                .target
                .push(insert_sandbox(pool, "suspended", None, Some(node)).await?),
            _ => {
                let id = insert_sandbox(pool, "deleted", None, None).await?;
                insert_execution(pool, id, "running", 0).await?;
                expected.executions.push(id);
            }
        }
        let references = node_references(pool, node, Some(NODE_NAME), 10).await?;
        assert_eq!(references, expected, "{case}");
        assert_eq!(unreferenced(node).await?, expected.is_empty(), "{case}");
        // The execution guard is by name: without one, nothing matches it.
        let nameless = node_references(pool, node, None, 10).await?;
        assert!(nameless.executions.is_empty(), "{case}");
        // Each id fills its own execution, so clear them for the next case.
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions SET active = FALSE WHERE k8s_node_name = $1"
        ))
        .bind(NODE_NAME)
        .execute(pool)
        .await?;
    }
    Ok(())
}
