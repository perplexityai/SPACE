use std::collections::BTreeSet;

use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::try_pg_test_db;
use pplx_space_sandbox_model::{ExecutionGeneration, SandboxId};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

use super::{not_placed_here_never_ran, superseded_executions};
use crate::k8s_executions::ownership_test_fixture::{insert_execution, insert_sandbox};

async fn insert_k8s_node(pool: &PgPool, ip: &str, k8s_node_name: &str) -> TestResult<NodeId> {
    let node_id = NodeId::new();
    sqlx::query(sql!(
        "INSERT INTO nodes (id, address, role, managed_by, state)
         VALUES ($1, $2::INET, 'worker', 'k8s', 'ready')"
    ))
    .bind(node_id)
    .bind(ip)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO node_k8s (node_id, k8s_node_name) VALUES ($1, $2)"
    ))
    .bind(node_id)
    .bind(k8s_node_name)
    .execute(pool)
    .await?;
    Ok(node_id)
}

async fn set_execution_node(
    pool: &PgPool,
    execution_id: Uuid,
    k8s_node_name: Option<&str>,
) -> TestResult {
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions SET k8s_node_name = $2 WHERE id = $1"
    ))
    .bind(execution_id)
    .bind(k8s_node_name)
    .execute(pool)
    .await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn not_placed_here_never_ran_enforces_every_placement_and_transition_exclusion() -> TestResult
{
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let this_node = insert_k8s_node(pool, "192.0.2.10", "k8s-worker-this").await?;
    let other_node = insert_k8s_node(pool, "192.0.2.11", "k8s-worker-other").await?;

    // Accepted 1: placed and actively running on another node.
    let on_other = insert_sandbox(pool, "started").await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET active_node_id = $2, target_node_id = $2 WHERE id = $1"
    ))
    .bind(on_other)
    .bind(other_node)
    .execute(pool)
    .await?;
    let on_other_exec = insert_execution(pool, on_other, 1, "running", true, Some("uid-1")).await?;
    set_execution_node(pool, on_other_exec.id, Some("k8s-worker-other")).await?;

    // Accepted 2: suspended with neither active nor target node, only retired execution.
    let suspended_unplaced = insert_sandbox(pool, "suspended").await?;
    let retired_exec = insert_execution(
        pool,
        suspended_unplaced,
        1,
        "suspended",
        false,
        Some("uid-2"),
    )
    .await?;
    set_execution_node(pool, retired_exec.id, Some("k8s-worker-this")).await?;

    // Excluded 1: active_node_id = this_node.
    let active_here = insert_sandbox(pool, "started").await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET active_node_id = $2 WHERE id = $1"
    ))
    .bind(active_here)
    .bind(this_node)
    .execute(pool)
    .await?;

    // Excluded 2: target_node_id = this_node while active_node_id IS NULL
    // (the suspended-execution reaper keeps target_node_id set).
    let target_here = insert_sandbox(pool, "suspended").await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET active_node_id = NULL, target_node_id = $2 WHERE id = $1"
    ))
    .bind(target_here)
    .bind(this_node)
    .execute(pool)
    .await?;

    // Excluded 3: lifecycle = 'creating'.
    let lifecycle_creating = insert_sandbox(pool, "creating").await?;

    // Excluded 4: lifecycle = 'restoring'.
    let lifecycle_restoring = insert_sandbox(pool, "restoring").await?;

    // Excluded 4b: lifecycle = 'starting' with NULL active/target node and no execution row.
    let lifecycle_starting = insert_sandbox(pool, "starting").await?;

    // Excluded 4c: lifecycle = 'resuming' with NULL active/target node and no execution row.
    let lifecycle_resuming = insert_sandbox(pool, "resuming").await?;

    // Excluded 4d: lifecycle = 'created' (not yet settled).
    let lifecycle_created = insert_sandbox(pool, "created").await?;

    // Excluded 5: holds a restore lease.
    let restore_leased = insert_sandbox(pool, "suspended").await?;
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET restore_lease_token = $2,
                restore_lease_expires_at = NOW() + INTERVAL '5 minutes'
          WHERE id = $1"
    ))
    .bind(restore_leased)
    .bind(Uuid::now_v7())
    .execute(pool)
    .await?;

    // Excluded 6: active execution has NULL k8s_node_name (not yet placed).
    let active_unplaced_exec = insert_sandbox(pool, "started").await?;
    let unplaced_exec =
        insert_execution(pool, active_unplaced_exec, 1, "creating", true, None).await?;
    set_execution_node(pool, unplaced_exec.id, None).await?;

    // Excluded 7: active execution names a k8s node absent from node_k8s.
    let active_unresolved_node = insert_sandbox(pool, "started").await?;
    let unresolved_exec = insert_execution(
        pool,
        active_unresolved_node,
        1,
        "running",
        true,
        Some("uid-7"),
    )
    .await?;
    set_execution_node(pool, unresolved_exec.id, Some("k8s-worker-unknown")).await?;

    // Excluded 8: active execution resolves to this_node via node_k8s even
    // when sandboxes.active_node_id is NULL.
    let active_exec_here = insert_sandbox(pool, "started").await?;
    let exec_here =
        insert_execution(pool, active_exec_here, 1, "running", true, Some("uid-8")).await?;
    set_execution_node(pool, exec_here.id, Some("k8s-worker-this")).await?;

    let all_ids = vec![
        on_other,
        suspended_unplaced,
        active_here,
        target_here,
        lifecycle_creating,
        lifecycle_restoring,
        lifecycle_starting,
        lifecycle_resuming,
        lifecycle_created,
        restore_leased,
        active_unplaced_exec,
        active_unresolved_node,
        active_exec_here,
    ];
    let matched: BTreeSet<SandboxId> = not_placed_here_never_ran(pool, &all_ids, this_node)
        .await?
        .into_iter()
        .collect();

    assert_eq!(
        matched,
        BTreeSet::from([on_other, suspended_unplaced]),
        "only sandboxes placed elsewhere or cleanly unplaced with no transition/lease/unresolved-active-execution may be returned"
    );

    // Moving `target_node_id` off `this_node` lifts the exclusion immediately.
    sqlx::query(sql!(
        "UPDATE sandboxes SET target_node_id = $2 WHERE id = $1"
    ))
    .bind(target_here)
    .bind(other_node)
    .execute(pool)
    .await?;
    let after_target_moved: BTreeSet<SandboxId> =
        not_placed_here_never_ran(pool, &[target_here], this_node)
            .await?
            .into_iter()
            .collect();
    assert_eq!(
        after_target_moved,
        BTreeSet::from([target_here]),
        "target_node_id exclusion must lift once target_node_id points elsewhere"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn superseded_executions_matches_backup_generation_fence_and_node_identity() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let this_node = insert_k8s_node(pool, "192.0.2.20", "k8s-sup-this").await?;
    let other_node = insert_k8s_node(pool, "192.0.2.21", "k8s-sup-other").await?;
    // Simulate a node re-registration: a different node_id owns its own k8s mapping,
    // while an old node_id still owns the old k8s_node_name.
    let reregistered_new_id = insert_k8s_node(pool, "192.0.2.22", "k8s-sup-rereg-new").await?;
    let _reregistered_old_id = insert_k8s_node(pool, "192.0.2.23", "k8s-sup-rereg-old").await?;

    let gen1 = ExecutionGeneration::new(1)?;

    // Accepted: g=1 retired on this_node, g=2 active AND materialized.
    let newer_active = insert_sandbox(pool, "started").await?;
    let e = insert_execution(pool, newer_active, 1, "suspended", false, Some("uid-a1")).await?;
    set_execution_node(pool, e.id, Some("k8s-sup-this")).await?;
    let e2 = insert_execution(pool, newer_active, 2, "running", true, Some("uid-a2")).await?;
    set_execution_node(pool, e2.id, Some("k8s-sup-other")).await?;

    // Excluded (failed + materialized): g=1 retired on this_node, g=2 failed
    // with pod_materialized_at set -> keep old VM.
    let newer_failed_materialized = insert_sandbox(pool, "failed").await?;
    let e = insert_execution(
        pool,
        newer_failed_materialized,
        1,
        "suspended",
        false,
        Some("uid-b1"),
    )
    .await?;
    set_execution_node(pool, e.id, Some("k8s-sup-this")).await?;
    let e2 = insert_execution(pool, newer_failed_materialized, 2, "failed", false, None).await?;
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions SET pod_materialized_at = NOW() WHERE id = $1"
    ))
    .bind(e2.id)
    .execute(pool)
    .await?;

    // Excluded (inactive + pod_uid): g=1 retired on this_node, g=2 retired with
    // non-blank pod_uid (not active) -> keep old VM.
    let newer_retired_pod_uid = insert_sandbox(pool, "suspended").await?;
    let e = insert_execution(
        pool,
        newer_retired_pod_uid,
        1,
        "suspended",
        false,
        Some("uid-c1"),
    )
    .await?;
    set_execution_node(pool, e.id, Some("k8s-sup-this")).await?;
    let _e2 = insert_execution(
        pool,
        newer_retired_pod_uid,
        2,
        "suspended",
        false,
        Some("uid-c2"),
    )
    .await?;

    // Excluded 0: g=1 retired as 'replaced' on this_node with NO newer
    // generation — backup fence refuses it, but eviction requires a newer
    // active or materialized execution before tearing down a local VM.
    let replaced_self = insert_sandbox(pool, "suspended").await?;
    let e = insert_execution(pool, replaced_self, 1, "replaced", false, Some("uid-d1")).await?;
    set_execution_node(pool, e.id, Some("k8s-sup-this")).await?;

    // Excluded 1: g=1 still active on this_node.
    let still_active = insert_sandbox(pool, "started").await?;
    let e = insert_execution(pool, still_active, 1, "running", true, Some("uid-e1")).await?;
    set_execution_node(pool, e.id, Some("k8s-sup-this")).await?;

    // Excluded 2: g=1 retired on this_node with no newer generation.
    let retired_no_newer = insert_sandbox(pool, "suspended").await?;
    let e = insert_execution(
        pool,
        retired_no_newer,
        1,
        "suspended",
        false,
        Some("uid-f1"),
    )
    .await?;
    set_execution_node(pool, e.id, Some("k8s-sup-this")).await?;

    // Excluded 3: g=1 retired on this_node, newer g=2 abandoned before materialization.
    let newer_unmaterialized = insert_sandbox(pool, "suspended").await?;
    let e = insert_execution(
        pool,
        newer_unmaterialized,
        1,
        "suspended",
        false,
        Some("uid-g1"),
    )
    .await?;
    set_execution_node(pool, e.id, Some("k8s-sup-this")).await?;
    let _e2 = insert_execution(pool, newer_unmaterialized, 2, "failed", false, Some("   ")).await?;

    // Excluded 3b: g=1 retired on this_node, newer g=2 active but NOT yet
    // materialized (reversible if g=2 retires before creating a pod).
    let newer_active_unmaterialized = insert_sandbox(pool, "started").await?;
    let e = insert_execution(
        pool,
        newer_active_unmaterialized,
        1,
        "suspended",
        false,
        Some("uid-g2-1"),
    )
    .await?;
    set_execution_node(pool, e.id, Some("k8s-sup-this")).await?;
    let _e2 =
        insert_execution(pool, newer_active_unmaterialized, 2, "starting", true, None).await?;

    // Excluded 3c: g=1 retired on this_node, newer g=2 active AND materialized
    // on the SAME node (may be restoring from local state on this node).
    let newer_active_same_node = insert_sandbox(pool, "started").await?;
    let e = insert_execution(
        pool,
        newer_active_same_node,
        1,
        "suspended",
        false,
        Some("uid-same-1"),
    )
    .await?;
    set_execution_node(pool, e.id, Some("k8s-sup-this")).await?;
    let e2 = insert_execution(
        pool,
        newer_active_same_node,
        2,
        "running",
        true,
        Some("uid-same-2"),
    )
    .await?;
    set_execution_node(pool, e2.id, Some("k8s-sup-this")).await?;

    // Excluded 3d: g=1 retired on this_node, newer g=2 active AND materialized
    // with empty/unknown node name (pod could still land on this node).
    let newer_active_empty_node = insert_sandbox(pool, "started").await?;
    let e = insert_execution(
        pool,
        newer_active_empty_node,
        1,
        "suspended",
        false,
        Some("uid-empty-1"),
    )
    .await?;
    set_execution_node(pool, e.id, Some("k8s-sup-this")).await?;
    let e2 = insert_execution(
        pool,
        newer_active_empty_node,
        2,
        "running",
        true,
        Some("uid-empty-2"),
    )
    .await?;
    set_execution_node(pool, e2.id, Some("   ")).await?;

    // Excluded 3e: g=1 retired on this_node, newer g=2 active AND materialized
    // with NULL node name.
    let newer_active_null_node = insert_sandbox(pool, "started").await?;
    let e = insert_execution(
        pool,
        newer_active_null_node,
        1,
        "suspended",
        false,
        Some("uid-null-1"),
    )
    .await?;
    set_execution_node(pool, e.id, Some("k8s-sup-this")).await?;
    let e2 = insert_execution(
        pool,
        newer_active_null_node,
        2,
        "running",
        true,
        Some("uid-null-2"),
    )
    .await?;
    set_execution_node(pool, e2.id, None).await?;

    // Excluded 4: g=1 retired and g=2 active on another node, but g=1 was recorded on other_node.
    let recorded_elsewhere = insert_sandbox(pool, "started").await?;
    let e = insert_execution(
        pool,
        recorded_elsewhere,
        1,
        "suspended",
        false,
        Some("uid-h1"),
    )
    .await?;
    set_execution_node(pool, e.id, Some("k8s-sup-other")).await?;
    let e2 = insert_execution(pool, recorded_elsewhere, 2, "running", true, Some("uid-h2")).await?;
    set_execution_node(pool, e2.id, Some("k8s-sup-other")).await?;

    // Excluded 5: g=1 recorded on k8s-sup-rereg-old (mapped to a different node_id)
    // and queried by reregistered_new_id; g=2 is active on another node so only
    // the g=1 ownership check excludes it.
    let rereg_sandbox = insert_sandbox(pool, "started").await?;
    let e = insert_execution(pool, rereg_sandbox, 1, "suspended", false, Some("uid-i1")).await?;
    set_execution_node(pool, e.id, Some("k8s-sup-rereg-old")).await?;
    let e2 = insert_execution(pool, rereg_sandbox, 2, "running", true, Some("uid-i2")).await?;
    set_execution_node(pool, e2.id, Some("k8s-sup-other")).await?;

    let candidates = vec![
        (newer_active, gen1),
        (newer_failed_materialized, gen1),
        (newer_retired_pod_uid, gen1),
        (replaced_self, gen1),
        (still_active, gen1),
        (retired_no_newer, gen1),
        (newer_unmaterialized, gen1),
        (newer_active_unmaterialized, gen1),
        (newer_active_same_node, gen1),
        (newer_active_empty_node, gen1),
        (newer_active_null_node, gen1),
        (recorded_elsewhere, gen1),
    ];
    let matched: BTreeSet<(SandboxId, ExecutionGeneration)> =
        superseded_executions(pool, &candidates, this_node)
            .await?
            .into_iter()
            .collect();
    assert_eq!(
        matched,
        BTreeSet::from([(newer_active, gen1)]),
        "superseded_executions must require g retired on this node AND a strictly newer active materialized generation on another node"
    );

    // Re-registered node_id does NOT own k8s-sup-rereg-old, so it must NOT
    // receive EXECUTION_SUPERSEDED for that execution.
    let rereg_matched =
        superseded_executions(pool, &[(rereg_sandbox, gen1)], reregistered_new_id).await?;
    assert!(
        rereg_matched.is_empty(),
        "a k8s_node_name mapped to a different node_id must not qualify as recorded on the querying node"
    );
    let _ = other_node;
    Ok(())
}
