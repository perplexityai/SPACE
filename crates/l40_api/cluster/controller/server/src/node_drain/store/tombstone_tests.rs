use pplx_space_accounts::NodeId;

use std::time::Duration;

use pplx_space_db_test_fixtures::{try_pg_test_db, try_pg_test_db_with_max_connections};
use pplx_space_node_model::NodeRole;
use pplx_space_node_registration_store::direct::admin_node;
use pplx_space_node_registration_store::direct::registry::{RegistryNodeWrite, register_node};
use pplx_space_node_registration_store::{K8sNodeRegistration, register_k8s_node};
use serde_json::Value;

use super::tests::seed;
use super::*;
use crate::node_drain::PHASE_TERMINATING;

use pplx_space_test_env::TestResult;

/// A `terminating` Kubernetes node registered as `node_name`.
async fn insert_terminating_k8s_node(
    pool: &PgPool,
    node_id: NodeId,
    node_name: &str,
) -> TestResult {
    seed::register_node(
        pool,
        node_id,
        node_name,
        "kube-uid",
        "10.0.0.99",
        "registered",
    )
    .await?;
    seed::start_drain(pool, node_id, PHASE_TERMINATING, None).await
}

/// A `terminating` Direct node, its `nodes` row as the Direct registry
/// writes it. Its `node_direct` row, which that registration writes in the
/// same transaction, is left out: nothing here reads it.
async fn insert_terminating_direct_node(pool: &PgPool, node_id: NodeId) -> TestResult {
    register_node(
        pool,
        node_id,
        &RegistryNodeWrite {
            address: Some("10.0.0.99"),
            role: NodeRole::Worker,
            managed_by: SubstrateKind::Space,
            state: None,
            stamp_heartbeat: false,
        },
    )
    .await?;
    seed::start_drain(pool, node_id, PHASE_TERMINATING, None).await
}

/// Whether `node_id` has a `nodes` row, and whether it is tombstoned.
async fn present_and_tombstoned(pool: &PgPool, node_id: NodeId) -> TestResult<(bool, bool)> {
    Ok((
        admin_node::<Value, Value>(pool, node_id).await?.is_some(),
        seed::tombstoned(pool, node_id).await?,
    ))
}

/// Deleting a terminating node leaves a tombstone keyed on the
/// deterministic SPACE node id, even after the `node_k8s` CASCADE
/// drops `k8s_node_name`. Without the tombstone, the daemon on the
/// still-running EC2 would re-bootstrap the row on its next heartbeat
/// and the orchestrator would re-drain the same node.
#[tokio::test(flavor = "current_thread")]
async fn delete_terminating_node_inserts_tombstone() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let node_name = format!("space-test-node-{}", node_id.as_uuid().simple());
    insert_terminating_k8s_node(&db.pool, node_id, &node_name).await?;

    let deleted = delete_terminating_node_and_record_tombstone(&db.pool, node_id).await?;
    assert!(deleted, "expected terminating row to be deleted");

    let remaining = admin_node::<Value, Value>(&db.pool, node_id).await?;
    assert_eq!(
        remaining.map(|node| node.id),
        None,
        "nodes row must be gone"
    );

    let (tomb_name, role, reason): (String, String, Option<String>) = sqlx::query_as(sql!(
        "SELECT k8s_node_name, role, reason FROM node_k8s_tombstones WHERE node_id = $1"
    ))
    .bind(node_id)
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(tomb_name, node_name);
    assert_eq!(role, "worker");
    assert_eq!(reason.as_deref(), Some("admin-terminate"));
    Ok(())
}

/// A node not in `terminating` (operator undrained between
/// `:terminate` and the reconciler tick) must be left alone and no
/// tombstone written.
#[tokio::test(flavor = "current_thread")]
async fn delete_terminating_node_is_noop_when_phase_drifted() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let node_name = format!("space-test-node-{}", node_id.as_uuid().simple());
    let registered = register_k8s_node(
        &mut *db.pool.acquire().await?,
        K8sNodeRegistration {
            node_id,
            name: &node_name,
            uid: "kube-uid",
            role: NodeRole::Worker,
            address: Some("10.0.0.99"),
            state: "registered",
            manage_state: true,
            instance_id: None,
        },
        |_| {},
    )
    .await?;
    if !registered {
        return Err("registering a new node must write its rows".into());
    }

    let deleted = delete_terminating_node_and_record_tombstone(&db.pool, node_id).await?;
    assert!(!deleted, "phase != terminating must be a no-op");

    let still_present = admin_node::<Value, Value>(&db.pool, node_id).await?;
    assert_eq!(
        still_present.map(|node| node.id),
        Some(node_id),
        "row must survive the no-op"
    );

    assert!(
        !seed::tombstoned(&db.pool, node_id).await?,
        "no tombstone for a no-op delete"
    );
    Ok(())
}

/// Both terminating-node statements bind the Kubernetes substrate: a direct
/// node in `terminating` is neither listed nor deleted, and gets no tombstone.
/// The delete's snapshot SELECT rejects the direct node before its DELETE
/// runs.
#[tokio::test(flavor = "current_thread")]
async fn terminating_direct_node_is_neither_listed_nor_deleted() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let k8s_node = NodeId::new();
    let direct_node = NodeId::new();
    let node_name = format!("space-test-node-{}", k8s_node.as_uuid().simple());
    insert_terminating_k8s_node(&db.pool, k8s_node, &node_name).await?;
    insert_terminating_direct_node(&db.pool, direct_node).await?;

    let listed = drain_reads::nodes_in_drain_phase(
        &db.pool,
        NodeDrainPhase::Terminating,
        SubstrateKind::Kubernetes,
    )
    .await?;
    assert_eq!(listed, vec![k8s_node]);

    assert!(!delete_terminating_node_and_record_tombstone(&db.pool, direct_node).await?);
    assert_eq!(
        present_and_tombstoned(&db.pool, direct_node).await?,
        (true, false),
        "the direct node is left alone"
    );

    assert!(delete_terminating_node_and_record_tombstone(&db.pool, k8s_node).await?);
    Ok(())
}

/// Run `delete_terminating_node_and_record_tombstone` on a terminating
/// Kubernetes node while a concurrent writer holds its row `FOR UPDATE`, as
/// an admin handler does before it writes, and then writes it: here the
/// drain-error write (`drain_write::set_drain_last_error`), which leaves the
/// node deletable. The delete's snapshot SELECT sees the committed row; its
/// DELETE parks on the row lock and re-evaluates its `WHERE` against the
/// version the writer commits. Returns whether the delete reported success,
/// then whether the node is still present and whether it is tombstoned.
///
/// With `racing` set to [`RacingWrite::Reregistration`] the writer instead
/// registers the node's Kubernetes Node under a new UID, which clears its v1
/// drain, so the version it commits is no longer `terminating`.
///
/// Waiting for the DELETE to block on the writer and joining the delete task
/// are each bounded by [`INTERLEAVING_BOUND`].
async fn delete_racing_row_lock(racing: RacingWrite) -> TestResult<Option<(bool, bool, bool)>> {
    let Some(db) = try_pg_test_db_with_max_connections(3).await? else {
        return Ok(None);
    };
    let node_id = NodeId::new();
    let node_name = format!("space-test-node-{}", node_id.as_uuid().simple());
    insert_terminating_k8s_node(&db.pool, node_id, &node_name).await?;

    let mut writer = db.pool.begin().await?;
    let writer_pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&mut *writer)
        .await?;
    if !locks::lock_node_for_update(&mut *writer, node_id).await? {
        return Err("the racing writer must find the node to lock".into());
    }
    match racing {
        RacingWrite::DrainError => {
            if !pplx_space_node_registration_store::drain_write::set_drain_last_error(
                &mut *writer,
                node_id,
                "synthetic concurrent write",
            )
            .await?
            {
                return Err("the racing writer must write the node it locked".into());
            }
        }
        RacingWrite::Reregistration => {
            let registered = register_k8s_node(
                &mut *writer,
                K8sNodeRegistration {
                    node_id,
                    name: &node_name,
                    uid: "kube-uid-replacement",
                    role: NodeRole::Worker,
                    address: Some("10.0.0.99"),
                    state: "registered",
                    manage_state: true,
                    instance_id: None,
                },
                |_| {},
            )
            .await?;
            if !registered {
                return Err("the re-registration must write the node it locked".into());
            }
        }
    }

    let delete = tokio::spawn({
        let pool = db.pool.clone();
        async move { delete_terminating_node_and_record_tombstone(&pool, node_id).await }
    });
    wait_for_backend_blocked_by(&db.pool, writer_pid).await?;
    writer.commit().await?;
    let deleted = tokio::time::timeout(INTERLEAVING_BOUND, delete)
        .await
        .map_err(|_| {
            format!(
                "terminating-node delete did not finish within {INTERLEAVING_BOUND:?} \
                 after the racing writer committed"
            )
        })???;

    let (present, tombstoned) = present_and_tombstoned(&db.pool, node_id).await?;
    Ok(Some((deleted, present, tombstoned)))
}

/// Bound on each step of the racing tests that waits on another connection.
const INTERLEAVING_BOUND: Duration = Duration::from_secs(5);

/// Poll until some backend is blocked by `holder_pid`: proof the delete passed
/// its snapshot SELECT and reached its DELETE before the racing writer
/// commits. Fails after [`INTERLEAVING_BOUND`].
async fn wait_for_backend_blocked_by(pool: &PgPool, holder_pid: i32) -> TestResult {
    let poll = async {
        let mut cadence = tokio::time::interval(Duration::from_millis(25));
        loop {
            cadence.tick().await;
            let blocked: bool = sqlx::query_scalar(sql!(
                "SELECT EXISTS (
                     SELECT 1
                       FROM pg_stat_activity
                      WHERE $1 = ANY(pg_blocking_pids(pid))
                 )"
            ))
            .bind(holder_pid)
            .fetch_one(pool)
            .await?;
            if blocked {
                return TestResult::Ok(());
            }
        }
    };
    tokio::time::timeout(INTERLEAVING_BOUND, poll)
        .await
        .map_err(|_| {
            format!(
                "terminating-node DELETE did not block on the racing writer (pid {holder_pid}) \
                 within {INTERLEAVING_BOUND:?}"
            )
        })?
}

/// The write a concurrent writer commits while the terminating delete is
/// parked on its row lock.
#[derive(Clone, Copy)]
enum RacingWrite {
    /// A write that leaves the node terminating: the drain's last error.
    DrainError,
    /// Registration of the node's Kubernetes Node under a new UID, which
    /// clears its v1 drain.
    Reregistration,
}

/// The DELETE re-checks the drain phase itself: a node whose drain a
/// re-registration cleared after the snapshot SELECT is left in place with
/// no tombstone.
#[tokio::test(flavor = "current_thread")]
async fn delete_skips_node_reregistered_after_snapshot() -> TestResult {
    let Some(outcome) = delete_racing_row_lock(RacingWrite::Reregistration).await? else {
        return Ok(());
    };
    assert_eq!(
        outcome,
        (false, true, false),
        "the DELETE must not remove a node that is no longer terminating at delete time"
    );
    Ok(())
}

/// The parked DELETE still matches once the racing writer commits, and the
/// node is replaced by its tombstone.
#[tokio::test(flavor = "current_thread")]
async fn delete_removes_node_still_kubernetes_after_racing_write() -> TestResult {
    let Some(outcome) = delete_racing_row_lock(RacingWrite::DrainError).await? else {
        return Ok(());
    };
    assert_eq!(outcome, (true, false, true));
    Ok(())
}
