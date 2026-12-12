use std::time::Duration;

use pplx_space_accounts::{NodeId, OrgId, UserId};
use pplx_space_db_test_fixtures::{
    SEED_ORG_ID, SEED_USER_ID, TestDbResult, insert_suspended_sandbox, pg_test_db,
};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use sqlx::PgPool;

use super::{current_state, list_candidates_after};

const LIVE: &[&str] = &["started"];
const PENDING: &[&str] = &["creating", "starting"];

async fn insert_direct_worker(pool: &PgPool, endpoint: &str) -> TestDbResult<NodeId> {
    let node_id = NodeId::new();
    sqlx::query(sql!(
        "INSERT INTO nodes (id, address, role, managed_by, state)
         VALUES ($1, '127.0.0.1', 'worker', 'space', 'registered')"
    ))
    .bind(node_id)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO node_direct (node_id, node_api_endpoint) VALUES ($1, $2)"
    ))
    .bind(node_id)
    .bind(endpoint)
    .execute(pool)
    .await?;
    Ok(node_id)
}

async fn insert_unplaced_started_direct_sandbox(
    pool: &PgPool,
    holding_node: NodeId,
) -> TestDbResult<SandboxId> {
    let id = insert_suspended_sandbox(
        pool,
        OrgId::from_uuid(SEED_ORG_ID),
        UserId::from_uuid(SEED_USER_ID),
    )
    .await?;
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET managed_by = 'space',
                lifecycle = 'started',
                placement = 'unplaced',
                active_node_id = NULL
          WHERE id = $1"
    ))
    .bind(id)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO sandbox_observed_states (sandbox_id, node_id, status)
         VALUES ($1, $2, 'running')"
    ))
    .bind(id)
    .bind(holding_node)
    .execute(pool)
    .await?;
    Ok(id)
}

#[tokio::test(flavor = "current_thread")]
async fn list_candidates_paginates_and_excludes_live_placed_workers() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let holding_node = insert_direct_worker(pool, "http://127.0.0.1:50051").await?;

    let mut unplaced = Vec::new();
    for _ in 0..3 {
        unplaced.push(insert_unplaced_started_direct_sandbox(pool, holding_node).await?);
    }
    unplaced.sort_unstable();

    // A sandbox actively placed on a live Direct worker is not execution-less.
    let placed = insert_unplaced_started_direct_sandbox(pool, holding_node).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET placement = 'on_node',
                active_node_id = $2
          WHERE id = $1"
    ))
    .bind(placed)
    .bind(holding_node)
    .execute(pool)
    .await?;

    let page_one =
        list_candidates_after(pool, LIVE, PENDING, Duration::from_mins(5), None, 2).await?;
    assert_eq!(page_one.len(), 2);
    assert_eq!(page_one[0].sandbox_id, unplaced[0]);
    assert_eq!(page_one[1].sandbox_id, unplaced[1]);

    let page_two = list_candidates_after(
        pool,
        LIVE,
        PENDING,
        Duration::from_mins(5),
        Some(page_one[1].sandbox_id),
        2,
    )
    .await?;
    assert_eq!(page_two.len(), 1);
    assert_eq!(page_two[0].sandbox_id, unplaced[2]);

    assert!(
        current_state(pool, unplaced[0], holding_node)
            .await?
            .is_some()
    );
    assert!(
        current_state(pool, unplaced[0], NodeId::new())
            .await?
            .is_none()
    );
    Ok(())
}
