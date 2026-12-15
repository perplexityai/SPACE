use std::time::Duration;

use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::{
    insert_pool_slot_receipt, pool_slot_receipt_state, try_pg_test_db,
};
use pplx_space_k8s_ids::PodUid;
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_snapshot_model::{ArtifactKind, LocalArtifactId};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

use super::*;
use crate::k8s_executions::ownership_test_fixture::{
    execution_state, insert_execution, insert_sandbox,
};

const STOP: &[&str] = &["failed", "quarantined", "deleted"];
const LIVE: &[&str] = &["started"];
const PENDING: &[&str] = &["creating", "starting"];

async fn insert_k8s_node(pool: &PgPool) -> TestResult<NodeId> {
    let node_id = NodeId::new();
    sqlx::query(sql!(
        "INSERT INTO nodes (id, address, role, managed_by, state)
         VALUES ($1, '127.0.0.1', 'worker', 'k8s', 'registered')"
    ))
    .bind(node_id)
    .execute(pool)
    .await?;
    Ok(node_id)
}

async fn observe_sandbox(pool: &PgPool, sandbox_id: SandboxId, node_id: NodeId) -> TestResult<()> {
    sqlx::query(sql!(
        "INSERT INTO sandbox_observed_states (sandbox_id, node_id, status)
         VALUES ($1, $2, 'running')"
    ))
    .bind(sandbox_id)
    .bind(node_id)
    .execute(pool)
    .await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn k8s_candidates_paginate_in_id_order_and_current_state_tracks_observation() -> TestResult<()>
{
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node_id = insert_k8s_node(pool).await?;
    let other_node = insert_k8s_node(pool).await?;

    let mut expected_ids = Vec::new();
    for _ in 0..3 {
        let id = insert_sandbox(pool, "started").await?;
        observe_sandbox(pool, id, node_id).await?;
        expected_ids.push(id);
    }
    expected_ids.sort_unstable();

    let first_page =
        list_k8s_candidates_after(pool, LIVE, PENDING, Duration::from_mins(5), None, 2).await?;
    assert_eq!(first_page.len(), 2);
    assert_eq!(first_page[0].sandbox_id, expected_ids[0]);
    assert_eq!(first_page[1].sandbox_id, expected_ids[1]);

    let second_page = list_k8s_candidates_after(
        pool,
        LIVE,
        PENDING,
        Duration::from_mins(5),
        Some(first_page[1].sandbox_id),
        2,
    )
    .await?;
    assert_eq!(second_page.len(), 1);
    assert_eq!(second_page[0].sandbox_id, expected_ids[2]);

    assert!(
        current_k8s_state(pool, expected_ids[0], node_id)
            .await?
            .is_some()
    );
    assert!(
        current_k8s_state(pool, expected_ids[0], other_node)
            .await?
            .is_none(),
        "a node that does not observe the sandbox yields None"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn suspend_and_quarantine_recheck_pod_guard_and_pin_holding_node() -> TestResult<()> {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node_id = insert_k8s_node(pool).await?;
    let stale_target_node = insert_k8s_node(pool).await?;

    // Suspend winning + losing cases on an active execution, including
    // overwriting a stale target_node_id so durability protects holding_node_id.
    let sbx_suspend = insert_sandbox(pool, "started").await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET target_node_id = $2 WHERE id = $1"
    ))
    .bind(sbx_suspend)
    .bind(stale_target_node)
    .execute(pool)
    .await?;
    observe_sandbox(pool, sbx_suspend, node_id).await?;
    let exec = insert_execution(pool, sbx_suspend, 1, "started", true, Some("uid-1")).await?;
    insert_pool_slot_receipt(pool, sbx_suspend, "bound").await?;
    let uid = PodUid::parse("uid-1").expect("valid pod uid");
    let wrong_uid = PodUid::parse("uid-other").expect("valid pod uid");
    let artifact_id = LocalArtifactId::from_uuid(Uuid::now_v7());

    let mut tx = pool.begin().await?;
    let lost = suspend_node_held_orphan(
        &mut *tx,
        sbx_suspend,
        STOP,
        SandboxLifecycle::Started,
        node_id,
        NodeHeldOrphanGuard::ActiveExecution {
            pod_name: &exec.pod_name,
            pod_uid: Some(&wrong_uid),
            pending_pod_lifecycles: PENDING,
            pending_stale_after: Duration::from_mins(5),
        },
        artifact_id,
        ArtifactKind::Full,
    )
    .await?;
    assert!(lost.is_none(), "mismatched pod UID must lose the guard");
    // Commit the refusal before reading through the pool: READ COMMITTED
    // hides an uncommitted delete from that read.
    tx.commit().await?;
    assert_eq!(
        pool_slot_receipt_state(pool, sbx_suspend).await?.as_deref(),
        Some("bound"),
        "a lost guard keeps the receipt"
    );

    let mut tx = pool.begin().await?;
    let won = suspend_node_held_orphan(
        &mut *tx,
        sbx_suspend,
        STOP,
        SandboxLifecycle::Started,
        node_id,
        NodeHeldOrphanGuard::ActiveExecution {
            pod_name: &exec.pod_name,
            pod_uid: Some(&uid),
            pending_pod_lifecycles: PENDING,
            pending_stale_after: Duration::from_mins(5),
        },
        artifact_id,
        ArtifactKind::Full,
    )
    .await?;
    tx.commit().await?;
    assert!(won.is_some());
    assert_eq!(pool_slot_receipt_state(pool, sbx_suspend).await?, None);
    assert_eq!(
        execution_state(pool, exec.id).await?,
        (false, "suspended".to_string())
    );
    let (lifecycle, active_node, target_node, placement_changed_at_is_null): (
        String,
        Option<NodeId>,
        Option<NodeId>,
        bool,
    ) = sqlx::query_as(sql!(
        "SELECT lifecycle,
                active_node_id,
                target_node_id,
                placement_changed_at IS NULL
           FROM sandboxes
          WHERE id = $1"
    ))
    .bind(sbx_suspend)
    .fetch_one(pool)
    .await?;
    assert_eq!(lifecycle, "suspended");
    assert_eq!(active_node, None);
    assert_eq!(target_node, Some(node_id));
    assert!(placement_changed_at_is_null);

    // Quarantine pins `active_node_id = holding_node_id` so node termination
    // keeps refusing while the holding node reports the local copy, stamps
    // `placement_changed_at`, and reports the retired `pre.active_node_id`.
    let sbx_quarantine = insert_sandbox(pool, "started").await?;
    observe_sandbox(pool, sbx_quarantine, node_id).await?;
    let mut tx = pool.begin().await?;
    let quarantined = quarantine_node_held_orphan(
        &mut *tx,
        sbx_quarantine,
        STOP,
        SandboxLifecycle::Started,
        node_id,
        NodeHeldOrphanGuard::NoActiveExecution {
            expected_active_node_id: None,
            pending_pod_lifecycles: PENDING,
            pending_stale_after: Duration::from_mins(5),
        },
    )
    .await?;
    tx.commit().await?;
    let quarantined = quarantined.expect("quarantine must succeed");
    assert_eq!(quarantined.active_node_id, None);
    let (q_lifecycle, q_active_node, q_placement_changed_at_set): (String, Option<NodeId>, bool) =
        sqlx::query_as(sql!(
            "SELECT lifecycle, active_node_id, placement_changed_at IS NOT NULL
               FROM sandboxes
              WHERE id = $1"
        ))
        .bind(sbx_quarantine)
        .fetch_one(pool)
        .await?;
    assert_eq!(q_lifecycle, "quarantined");
    assert_eq!(q_active_node, Some(node_id));
    assert!(q_placement_changed_at_set);

    // Active-execution quarantine refuses a mismatched pod UID without
    // mutating either the sandbox or execution row, and succeeds once the
    // matching UID is presented.
    let sbx_quarantine_exec = insert_sandbox(pool, "started").await?;
    observe_sandbox(pool, sbx_quarantine_exec, node_id).await?;
    let q_exec = insert_execution(
        pool,
        sbx_quarantine_exec,
        1,
        "started",
        true,
        Some("uid-q-1"),
    )
    .await?;
    let q_uid = PodUid::parse("uid-q-1").expect("valid pod uid");
    insert_pool_slot_receipt(pool, sbx_quarantine_exec, "bound").await?;

    let mut tx = pool.begin().await?;
    let refused_q = quarantine_node_held_orphan(
        &mut *tx,
        sbx_quarantine_exec,
        STOP,
        SandboxLifecycle::Started,
        node_id,
        NodeHeldOrphanGuard::ActiveExecution {
            pod_name: &q_exec.pod_name,
            pod_uid: Some(&wrong_uid),
            pending_pod_lifecycles: PENDING,
            pending_stale_after: Duration::from_mins(5),
        },
    )
    .await?;
    tx.commit().await?;
    assert!(refused_q.is_none());
    assert_eq!(
        pool_slot_receipt_state(pool, sbx_quarantine_exec)
            .await?
            .as_deref(),
        Some("bound"),
        "a refused quarantine keeps the receipt"
    );
    assert_eq!(
        execution_state(pool, q_exec.id).await?,
        (true, "started".to_string())
    );
    let (refused_lifecycle, refused_active_node): (String, Option<NodeId>) = sqlx::query_as(sql!(
        "SELECT lifecycle, active_node_id FROM sandboxes WHERE id = $1"
    ))
    .bind(sbx_quarantine_exec)
    .fetch_one(pool)
    .await?;
    assert_eq!(refused_lifecycle, "started");
    assert_eq!(refused_active_node, None);

    let mut tx = pool.begin().await?;
    let quarantined_exec = quarantine_node_held_orphan(
        &mut *tx,
        sbx_quarantine_exec,
        STOP,
        SandboxLifecycle::Started,
        node_id,
        NodeHeldOrphanGuard::ActiveExecution {
            pod_name: &q_exec.pod_name,
            pod_uid: Some(&q_uid),
            pending_pod_lifecycles: PENDING,
            pending_stale_after: Duration::from_mins(5),
        },
    )
    .await?;
    tx.commit().await?;
    let quarantined_exec = quarantined_exec.expect("matching UID must quarantine");
    assert_eq!(
        pool_slot_receipt_state(pool, sbx_quarantine_exec).await?,
        None
    );
    assert_eq!(quarantined_exec.active_node_id, None);
    assert_eq!(
        execution_state(pool, q_exec.id).await?,
        (false, "quarantined".to_string())
    );
    let (qe_lifecycle, qe_active_node, qe_placement_changed_at_set): (
        String,
        Option<NodeId>,
        bool,
    ) = sqlx::query_as(sql!(
        "SELECT lifecycle, active_node_id, placement_changed_at IS NOT NULL
           FROM sandboxes
          WHERE id = $1"
    ))
    .bind(sbx_quarantine_exec)
    .fetch_one(pool)
    .await?;
    assert_eq!(qe_lifecycle, "quarantined");
    assert_eq!(qe_active_node, Some(node_id));
    assert!(qe_placement_changed_at_set);
    Ok(())
}
