//! The orphaned-nodes sweep: Kubernetes node rows whose instance is gone
//! outside the drain path ([`candidates`]), and their guarded delete
//! ([`delete_if_orphan`]), plus the forced-drain handoff for non-empty gone
//! workers ([`pinned_candidates`] and [`start_forced_drain_if_gone`]).
//!
//! Both read the same eligibility:
//!
//! - `managed_by` is the Kubernetes substrate: Direct rows are owned by a
//!   different lifecycle.
//! - `drain_phase IS NULL` and no engine (`drain_engine IS NULL`): a row in
//!   a drain phase belongs to node drain and the drained-node terminator,
//!   and a v2 drain's row (whose cancel pending has no phase) to the v2
//!   loop. A row under an engine this build doesn't know is someone's drain
//!   too, so it is never a candidate.
//! - `node_unheld_by_sandbox` guards empty and durable-suspended orphan
//!   deletion ([`candidates`] / [`delete_if_orphan`]): no sandbox outside
//!   `failed` and `deleted` names the node through `active_node_id`, no
//!   non-terminal sandbox names it through `target_node_id` unless it is
//!   `suspended`, durably portable, and has no in-flight snapshot upload,
//!   no non-terminal sandbox has an in-flight upload sourced from the node, and
//!   no non-terminal sandbox has a bound volume whose bytes the node holds.
//!   `quarantined` is not terminal here: it keeps the node association until an
//!   operator or a healer releases the sandbox.
//! - `handoff_eligible_by_sandbox` guards the forced-drain handoff
//!   ([`pinned_candidates`] / [`start_forced_drain_if_gone`]): the worker fails
//!   `node_unheld_by_sandbox`, holds no `quarantined` sandbox, holds no bound
//!   volume of a non-terminal sandbox (`bound_volume_holds_node`: no drain
//!   moves that sandbox), and holds no
//!   active resident counted by the drained-node terminator's residency guard
//!   that v1's gone-node bulk give-up spares (outside `RESIDENT_LIFECYCLES`, or
//!   marked `suspending` with [`recoverable_suspend_snapshot_exists`]). Workers
//!   held by unreleasable sandboxes stay parked outside both paths.
//!
//! The delete locks `nodes` `FOR UPDATE` then `node_k8s` `FOR SHARE` matching
//! `expected_uid` (`nodes -> node_k8s` lock order): `nodes.id` derives from the
//! Kubernetes node name, so a replacement instance behind the same name lands
//! on the same row, and its registration moves the uid. The handoff takes the
//! same two locks in the same order.

use std::sync::LazyLock;

use pplx_space_accounts::NodeId;
use pplx_space_node_model::{NodeDrainMode, NodeDrainPhase, NodeRole, SubstrateKind};
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_portability::{
    bound_volume_holds_node, node_unheld_by_sandbox, recoverable_suspend_snapshot_exists,
};
use pplx_space_sandbox_residency::{non_resident_lifecycle_exclusion, resident_lifecycle};
use pplx_space_sql_locator::sql;

/// Two-valued SQL fragment evaluating to TRUE iff `node_expr` is held by at
/// least one non-terminal sandbox and every holder can release under v1's
/// gone-node forced drain and [`crate::drained_node::delete_if_orphan`].
fn handoff_eligible_by_sandbox(node_expr: &str) -> String {
    let unheld = node_unheld_by_sandbox(node_expr);
    let terminator_holds = non_resident_lifecycle_exclusion("s");
    let v1_clears = resident_lifecycle("s");
    let recoverable = recoverable_suspend_snapshot_exists("s");
    let bound_volume = bound_volume_holds_node(node_expr);
    format!(
        "(\n\
             NOT {unheld}\n\
             AND NOT EXISTS (\n\
                 SELECT 1 FROM sandboxes s\n\
                  WHERE s.active_node_id = {node_expr}\n\
                    AND {terminator_holds}\n\
                    AND (\n\
                        NOT ({v1_clears})\n\
                        OR (\n\
                            s.lifecycle = 'suspending'\n\
                            AND s.evacuation_restore_target IS NOT NULL\n\
                            AND {recoverable}\n\
                        )\n\
                    )\n\
             )\n\
             AND NOT EXISTS (\n\
                 SELECT 1 FROM sandboxes s\n\
                  WHERE s.target_node_id = {node_expr}\n\
                    AND s.lifecycle = 'quarantined'\n\
             )\n\
             AND NOT {bound_volume}\n\
         )"
    )
}

/// A Kubernetes node row eligible for the orphaned-nodes delete, with its
/// registration as the scan read it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrphanCandidateRow {
    pub node_id: NodeId,
    pub k8s_node_name: String,
    pub k8s_node_uid: Option<String>,
}

/// A pinned undrained v1 Kubernetes worker row absent from the live `Node`
/// reflector, with its recorded `k8s_node_uid` and EC2 `instance_id`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PinnedOrphanCandidateRow {
    pub node_id: NodeId,
    pub k8s_node_name: String,
    pub k8s_node_uid: Option<String>,
    pub instance_id: Option<String>,
}

/// Up to `limit` eligible rows (see the module docs) with a Kubernetes node
/// name, by id, after `after` (`None` = from the start). The caller pages
/// through the ids across ticks, so a front of live nodes can't starve the
/// rest.
pub async fn candidates(
    executor: impl Executor<'_>,
    after: Option<NodeId>,
    limit: i64,
) -> Result<Vec<OrphanCandidateRow>, DbError> {
    static QUERY: LazyLock<String> = LazyLock::new(|| {
        let unheld = node_unheld_by_sandbox("n.id");
        sql!(format!(
            "SELECT n.id, k.k8s_node_name, k.k8s_node_uid
             FROM nodes n
             JOIN node_k8s k ON k.node_id = n.id
             WHERE n.managed_by = $3
               AND n.drain_phase IS NULL
               AND n.drain_engine IS NULL
               AND k.k8s_node_name IS NOT NULL
               AND ($1::UUID IS NULL OR n.id > $1)
               AND {unheld}
             ORDER BY n.id ASC
             LIMIT $2"
        ))
    });
    let rows: Vec<(NodeId, String, Option<String>)> =
        sqlx::query_as(sqlx::AssertSqlSafe(QUERY.as_str()))
            .bind(after)
            .bind(limit)
            .bind(SubstrateKind::Kubernetes)
            .fetch_all(executor.into_sqlx())
            .await?;
    Ok(rows
        .into_iter()
        .map(
            |(node_id, k8s_node_name, k8s_node_uid)| OrphanCandidateRow {
                node_id,
                k8s_node_name,
                k8s_node_uid,
            },
        )
        .collect())
}

/// Delete `node_id`'s row while it is still eligible (see the module docs)
/// and its `node_k8s.k8s_node_uid` is still `expected_uid`, under
/// `nodes -> node_k8s` lock order ([`crate::locks::lock_node_for_update`] then
/// [`crate::locks::share_lock_k8s_registration_with_uid`]). Returns whether
/// the row was deleted. Caller must pass its open transaction.
///
/// A missing `node_k8s` row or a `k8s_node_uid` that appeared or moved since
/// the scan refuses without deleting.
pub async fn delete_if_orphan<C>(
    tx: &mut C,
    node_id: NodeId,
    expected_uid: Option<&str>,
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    static QUERY: LazyLock<String> = LazyLock::new(|| {
        let unheld = node_unheld_by_sandbox("$1");
        sql!(format!(
            "DELETE FROM nodes n
             WHERE n.id = $1
               AND n.managed_by = $3
               AND n.drain_phase IS NULL
               AND n.drain_engine IS NULL
               AND EXISTS (
                   SELECT 1 FROM node_k8s k
                    WHERE k.node_id = $1
                      AND k.k8s_node_uid IS NOT DISTINCT FROM $2
               )
               AND {unheld}"
        ))
    });
    if !crate::locks::lock_node_for_update(&mut *tx, node_id).await? {
        return Ok(false);
    }
    if !crate::locks::share_lock_k8s_registration_with_uid(&mut *tx, node_id, expected_uid).await? {
        return Ok(false);
    }
    let result = sqlx::query(sqlx::AssertSqlSafe(QUERY.as_str()))
        .bind(node_id)
        .bind(expected_uid)
        .bind(SubstrateKind::Kubernetes)
        .execute(tx.into_sqlx())
        .await?;
    Ok(result.rows_affected() > 0)
}

/// Up to `limit` undrained v1 Kubernetes worker rows whose `k8s_node_name` is
/// absent from `live_k8s_node_names` and whose sandbox holders can all release
/// under v1 forced drain (`handoff_eligible_by_sandbox`, `n.id > after`, paired
/// with [`start_forced_drain_if_gone`]).
pub async fn pinned_candidates(
    executor: impl Executor<'_>,
    after: Option<NodeId>,
    limit: i64,
    live_k8s_node_names: &[String],
) -> Result<Vec<PinnedOrphanCandidateRow>, DbError> {
    static QUERY: LazyLock<String> = LazyLock::new(|| {
        let eligible = handoff_eligible_by_sandbox("n.id");
        sql!(format!(
            "SELECT n.id, k.k8s_node_name, k.k8s_node_uid, k.instance_id
               FROM nodes n
               JOIN node_k8s k ON k.node_id = n.id
              WHERE n.managed_by = $3
                AND n.role = $4
                AND n.drain_phase IS NULL
                AND n.drain_engine IS NULL
                AND k.k8s_node_name IS NOT NULL
                AND NOT (k.k8s_node_name = ANY($5))
                AND ($1::UUID IS NULL OR n.id > $1)
                AND {eligible}
              ORDER BY n.id ASC
              LIMIT $2"
        ))
    });

    let rows: Vec<(NodeId, String, Option<String>, Option<String>)> =
        sqlx::query_as(sqlx::AssertSqlSafe(QUERY.as_str()))
            .bind(after)
            .bind(limit)
            .bind(SubstrateKind::Kubernetes)
            .bind(NodeRole::Worker.as_str())
            .bind(live_k8s_node_names)
            .fetch_all(executor.into_sqlx())
            .await?;
    Ok(rows
        .into_iter()
        .map(
            |(node_id, k8s_node_name, k8s_node_uid, instance_id)| PinnedOrphanCandidateRow {
                node_id,
                k8s_node_name,
                k8s_node_uid,
                instance_id,
            },
        )
        .collect())
}

/// Start a v1 `forced` drain on a pinned undrained Kubernetes worker confirmed
/// gone in Kubernetes and EC2, re-checking `(k8s_node_uid, instance_id)` under
/// `nodes -> node_k8s` lock order ([`crate::locks::lock_node_for_update`]
/// then [`crate::locks::share_lock_k8s_identity`]). Caller must pass its open
/// transaction, with the `nodes` row as that transaction's first lock.
///
/// The `nodes` lock is `FOR UPDATE` and not the weaker `FOR NO KEY UPDATE` the
/// write itself takes: the guard reads `volumes` and `sandboxes` in the
/// statement's own snapshot, and a transaction that holds `FOR KEY SHARE` on
/// this row while it adds a holder passes `FOR NO KEY UPDATE`. Behind
/// `FOR UPDATE` that transaction has committed before the guarded statement
/// starts, or waits for this one to commit.
pub async fn start_forced_drain_if_gone<C>(
    tx: &mut C,
    node_id: NodeId,
    expected_uid: Option<&str>,
    expected_instance_id: &str,
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    static QUERY: LazyLock<String> = LazyLock::new(|| {
        let eligible = handoff_eligible_by_sandbox("$1");
        sql!(format!(
            "UPDATE nodes n
                SET drain_phase = $5,
                    drain_mode = $6,
                    drain_started_at = NOW(),
                    drain_last_error = NULL,
                    terminate_decrement_capacity = FALSE
              WHERE n.id = $1
                AND n.managed_by = $3
                AND n.role = $4
                AND n.drain_phase IS NULL
                AND n.drain_engine IS NULL
                AND EXISTS (
                    SELECT 1 FROM node_k8s k
                     WHERE k.node_id = $1
                       AND k.k8s_node_name IS NOT NULL
                       AND k.k8s_node_uid IS NOT DISTINCT FROM $2
                       AND k.instance_id = $7
                )
                AND {eligible}"
        ))
    });

    if expected_instance_id.is_empty() {
        return Ok(false);
    }
    if !crate::locks::lock_node_for_update(&mut *tx, node_id).await? {
        return Ok(false);
    }
    let Some((uid, instance_id)) = crate::locks::share_lock_k8s_identity(&mut *tx, node_id).await?
    else {
        return Ok(false);
    };
    if uid.as_deref() != expected_uid || instance_id.as_deref() != Some(expected_instance_id) {
        return Ok(false);
    }

    let result = sqlx::query(sqlx::AssertSqlSafe(QUERY.as_str()))
        .bind(node_id)
        .bind(expected_uid)
        .bind(SubstrateKind::Kubernetes)
        .bind(NodeRole::Worker.as_str())
        .bind(NodeDrainPhase::Draining.as_str())
        .bind(NodeDrainMode::Forced)
        .bind(expected_instance_id)
        .execute(tx.into_sqlx())
        .await?;
    Ok(result.rows_affected() > 0)
}

#[cfg(test)]
mod tests;
