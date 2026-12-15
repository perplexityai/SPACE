//! Reads and guarded writes for execution-less Kubernetes and Direct sandboxes
//! that a worker node still reports in `sandbox_observed_states`.
//!
//! [`list_k8s_candidates_after`] scans Kubernetes-managed rows in keyset pages
//! ordered by [`SandboxId`], [`current_k8s_state`] re-reads a candidate's
//! placement and active execution before issuing a worker teardown RPC, and
//! [`suspend_node_held_orphan`] / [`quarantine_node_held_orphan`] settle rows
//! whose hold cap expired. Both settlement writes take
//! [`super::lock_orphan_observation`] before locking `sandboxes` (`FOR UPDATE`),
//! matching [`super::recover_orphan_to_suspended`]'s lock order against
//! node-state publication.

use std::sync::LazyLock;
use std::time::Duration;

use pplx_space_accounts::NodeId;
use pplx_space_k8s_ids::PodUid;
use pplx_space_node_model::SubstrateKind;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_sandbox_portability::deleting_snapshot_matches_artifact;
use pplx_space_sandbox_residency::node_observes_sandbox;
use pplx_space_snapshot_model::{ArtifactKind, ArtifactOrigin, LocalArtifactId};
use pplx_space_sql_locator::sql;

use super::OrphanResolution;

#[cfg(test)]
mod tests;

/// One Kubernetes-managed sandbox row still reported in `sandbox_observed_states`,
/// paired with its active and latest execution facts.
#[derive(Debug, Clone, PartialEq, sqlx::FromRow)]
pub struct NodeHeldK8sCandidateRow {
    pub sandbox_id: SandboxId,
    pub lifecycle: SandboxLifecycle,
    pub lifecycle_age_secs: f64,
    pub holding_node_id: NodeId,
    pub active_node_id: Option<NodeId>,
    pub pod_name: Option<String>,
    pub pod_namespace: Option<String>,
    pub pod_uid: Option<String>,
    pub execution_generation: Option<i64>,
    pub active_exec_state: Option<String>,
    pub active_exec_updated_at_micros: Option<i64>,
    pub active_exec_stale: Option<bool>,
    pub latest_is_forgotten: bool,
}

/// Keyset page of Kubernetes-managed rows in `live_lifecycles` or
/// `pending_lifecycles` whose restore lease is absent or expired and that a
/// node still reports in `sandbox_observed_states` (`after = None` starts at
/// the first [`SandboxId`]).
pub async fn list_k8s_candidates_after(
    executor: impl Executor<'_>,
    live_lifecycles: &[&str],
    pending_lifecycles: &[&str],
    pending_stale_after: Duration,
    after: Option<SandboxId>,
    limit: i64,
) -> Result<Vec<NodeHeldK8sCandidateRow>, DbError> {
    let stale_secs = pending_stale_after.as_secs_f64();
    Ok(sqlx::query_as::<_, NodeHeldK8sCandidateRow>(sql!(
        "SELECT s.id AS sandbox_id,
                s.lifecycle,
                GREATEST(
                    EXTRACT(EPOCH FROM (NOW() - s.lifecycle_changed_at))::DOUBLE PRECISION,
                    0.0
                ) AS lifecycle_age_secs,
                sos.node_id AS holding_node_id,
                s.active_node_id,
                e.pod_name,
                e.pod_namespace,
                NULLIF(BTRIM(e.pod_uid), '') AS pod_uid,
                COALESCE(e.generation, latest.generation) AS execution_generation,
                e.state AS active_exec_state,
                (EXTRACT(EPOCH FROM e.updated_at) * 1000000)::BIGINT AS active_exec_updated_at_micros,
                (e.updated_at <= NOW() - ($4 * INTERVAL '1 second')) AS active_exec_stale,
                COALESCE(latest.is_forgotten, FALSE) AS latest_is_forgotten
           FROM sandboxes s
           JOIN sandbox_observed_states sos
             ON sos.sandbox_id = s.id
            AND (s.active_node_id IS NULL OR sos.node_id = s.active_node_id)
           LEFT JOIN sandbox_k8s_executions e
             ON e.sandbox_id = s.id
            AND e.active
           LEFT JOIN LATERAL (
               SELECT l.generation,
                      (l.state = 'forgotten') AS is_forgotten
                 FROM sandbox_k8s_executions l
                WHERE l.sandbox_id = s.id
                ORDER BY l.generation DESC
                LIMIT 1
           ) latest ON TRUE
          WHERE s.managed_by = $1
            AND (s.restore_lease_expires_at IS NULL OR s.restore_lease_expires_at <= NOW())
            AND (s.lifecycle = ANY($2) OR s.lifecycle = ANY($3))
            AND ($5::UUID IS NULL OR s.id > $5)
          ORDER BY s.id ASC
          LIMIT $6"
    ))
    .bind(SubstrateKind::Kubernetes)
    .bind(live_lifecycles)
    .bind(pending_lifecycles)
    .bind(stale_secs)
    .bind(after)
    .bind(limit)
    .fetch_all(executor.into_sqlx())
    .await?)
}

/// Current lifecycle, placement, restore-lease, and active-execution snapshot
/// of a Kubernetes-managed row still observed by `holding_node_id`.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct CurrentK8sNodeHeldState {
    pub lifecycle: SandboxLifecycle,
    pub active_node_id: Option<NodeId>,
    pub restore_lease_live: bool,
    pub pod_name: Option<String>,
    pub pod_namespace: Option<String>,
    pub pod_uid: Option<String>,
    pub active_exec_state: Option<String>,
    pub active_exec_updated_at_micros: Option<i64>,
}

/// Re-reads `sandbox_id` when it is still Kubernetes-managed and observed by
/// `holding_node_id` in `sandbox_observed_states`; `None` when it moved on or
/// is no longer observed by that node.
pub async fn current_k8s_state(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    holding_node_id: NodeId,
) -> Result<Option<CurrentK8sNodeHeldState>, DbError> {
    static QUERY: LazyLock<String> = LazyLock::new(|| {
        let node_observes = node_observes_sandbox("s", "$2");
        sql!(format!(
            "SELECT s.lifecycle,
                    s.active_node_id,
                    (s.restore_lease_expires_at IS NOT NULL AND s.restore_lease_expires_at > NOW())
                        AS restore_lease_live,
                    e.pod_name,
                    e.pod_namespace,
                    NULLIF(BTRIM(e.pod_uid), '') AS pod_uid,
                    e.state AS active_exec_state,
                    (EXTRACT(EPOCH FROM e.updated_at) * 1000000)::BIGINT
                        AS active_exec_updated_at_micros
               FROM sandboxes s
               LEFT JOIN sandbox_k8s_executions e
                 ON e.sandbox_id = s.id
                AND e.active
              WHERE s.id = $1
                AND s.managed_by = $3
                AND {node_observes}"
        ))
    });

    Ok(
        sqlx::query_as::<_, CurrentK8sNodeHeldState>(sqlx::AssertSqlSafe(QUERY.as_str()))
            .bind(sandbox_id)
            .bind(holding_node_id)
            .bind(SubstrateKind::Kubernetes)
            .fetch_optional(executor.into_sqlx())
            .await?,
    )
}

/// Execution precondition re-checked when settling an execution-less sandbox
/// row that a node still reports in `sandbox_observed_states`.
#[derive(Debug, Clone, Copy)]
pub enum NodeHeldOrphanGuard<'a> {
    /// The row still carries the active Kubernetes execution whose pod was
    /// verified absent or terminated, and its `creating`/`recovering` or
    /// pending-pod state is not fresher than `pending_stale_after`.
    ActiveExecution {
        pod_name: &'a str,
        pod_uid: Option<&'a PodUid>,
        pending_pod_lifecycles: &'a [&'a str],
        pending_stale_after: Duration,
    },
    /// The row has no active Kubernetes execution (either a Direct row or a
    /// Kubernetes row whose latest execution was forgotten or never created),
    /// still carries `expected_active_node_id` (`None` when observed unplaced),
    /// and when in `pending_pod_lifecycles` has stayed in that lifecycle for at
    /// least `pending_stale_after` unless its latest Kubernetes execution is
    /// already `forgotten`.
    NoActiveExecution {
        expected_active_node_id: Option<NodeId>,
        pending_pod_lifecycles: &'a [&'a str],
        pending_stale_after: Duration,
    },
}

/// Whether a `snapshots` row in `state = 'deleting'` matches `artifact_id` and
/// `artifact_kind` for `sandbox_id` under [`deleting_snapshot_matches_artifact`].
pub async fn artifact_snapshot_is_deleting<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    artifact_id: LocalArtifactId,
    artifact_kind: ArtifactKind,
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    static QUERY: LazyLock<String> = LazyLock::new(|| {
        let deleting_snapshot = deleting_snapshot_matches_artifact("$1", "$2", "$3");
        sql!(format!("SELECT {deleting_snapshot}"))
    });
    Ok(
        sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(QUERY.as_str()))
            .bind(sandbox_id)
            .bind(artifact_id.as_uuid())
            .bind(artifact_kind.as_str())
            .fetch_one(tx.into_sqlx())
            .await?,
    )
}

/// Acquire the observation advisory lock and then the `sandboxes` row lock in
/// separate `READ COMMITTED` statements before running a node-hold settlement.
///
/// Separating the `FOR UPDATE` row lock from the settlement `UPDATE` is
/// load-bearing: in PostgreSQL `READ COMMITTED`, a single `UPDATE ... FOR UPDATE`
/// evaluates `EXISTS` / `NOT EXISTS` subqueries over unlocked tables
/// (`snapshots`, `sandbox_k8s_executions`) against the statement snapshot taken
/// before the row-lock wait. Taking the sandbox row lock first gives the
/// settlement statement a fresh post-lock snapshot so concurrent snapshot
/// retention `deleting` claims and Kubernetes execution materializations are
/// visible to its guards.
async fn lock_sandbox_for_node_hold_settlement<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    caller: &str,
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let read_committed: bool = sqlx::query_scalar(sql!(
        "SELECT current_setting('transaction_isolation') = 'read committed'"
    ))
    .fetch_one((&mut *tx).into_sqlx())
    .await?;
    if !read_committed {
        return Err(DbError::from(sqlx::Error::InvalidArgument(format!(
            "{caller} requires a READ COMMITTED transaction"
        ))));
    }
    super::lock_orphan_observation(&mut *tx, sandbox_id).await?;
    crate::row_locks::lock_exists(&mut *tx, sandbox_id).await
}

/// Finalize a node-held execution-less row as `suspended` after the holding
/// node's teardown-suspend captured and published `artifact_id` (`artifact_kind`,
/// origin `suspend`). Returns what it wrote, or `None` when the row moved on.
///
/// Writes an **operation step** / **inference** settlement: requires a
/// `READ COMMITTED` transaction, acquires [`super::lock_orphan_observation`]
/// and then locks the `sandboxes` row `FOR UPDATE` in a separate statement,
/// then re-checks on the post-lock statement snapshot that the row is still in
/// `expected_lifecycle`, not in `stop_lifecycles`, has no live restore lease,
/// is unplaced or placed on `holding_node_id`, still matches `guard`, is still
/// observed by `holding_node_id` in `sandbox_observed_states`, and has no
/// `deleting` snapshot matching `artifact_id`. Retires any active Kubernetes
/// execution as `suspended`, resets open port exposures, unplaces the row
/// (clearing `placement_changed_at`), and pins `target_node_id` to
/// `holding_node_id` so snapshot upload durability gates keep protecting the
/// source node that captured `artifact_id`.
#[allow(
    clippy::too_many_arguments,
    reason = "each argument carries a distinct transition fence, guard, or artifact identity"
)]
pub async fn suspend_node_held_orphan<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    stop_lifecycles: &[&str],
    expected_lifecycle: SandboxLifecycle,
    holding_node_id: NodeId,
    guard: NodeHeldOrphanGuard<'_>,
    artifact_id: LocalArtifactId,
    artifact_kind: ArtifactKind,
) -> Result<Option<OrphanResolution>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    static ACTIVE_EXECUTION_QUERY: LazyLock<String> = LazyLock::new(|| {
        let node_observes = node_observes_sandbox("s", "$4");
        let deleting_snapshot = deleting_snapshot_matches_artifact("s.id", "$5", "$6");
        sql!(format!(
            "WITH pre AS (
                 SELECT s.id,
                        s.lifecycle AS from_lifecycle,
                        s.active_node_id
                   FROM sandboxes s
                   JOIN sandbox_k8s_executions e
                     ON e.sandbox_id = s.id
                    AND e.active
                    AND e.pod_name = $7
                    AND NULLIF(BTRIM(e.pod_uid), '') IS NOT DISTINCT FROM $8
                  WHERE s.id = $1
                    AND s.lifecycle <> ALL($2)
                    AND s.lifecycle = $3
                    AND (s.active_node_id IS NULL OR s.active_node_id = $4)
                    AND (s.restore_lease_expires_at IS NULL OR s.restore_lease_expires_at <= NOW())
                    AND (
                        (
                            NOT (s.lifecycle = ANY($10))
                            AND (
                                e.state NOT IN ('creating', 'recovering')
                                OR e.updated_at <= NOW() - ($11 * INTERVAL '1 second')
                            )
                        )
                        OR (
                            s.lifecycle = ANY($10)
                            AND e.updated_at <= NOW() - ($11 * INTERVAL '1 second')
                        )
                    )
                    AND {node_observes}
                    AND NOT ({deleting_snapshot})
                  FOR UPDATE OF s, e
             ),
             updated_sandbox AS (
                 UPDATE sandboxes s
                    SET lifecycle = 'suspended',
                        placement = 'unplaced',
                        active_node_id = NULL,
                        command_ready_pending = FALSE,
                        target_node_id = $4,
                        placement_changed_at = NULL,
                        current_local_artifact_id = $5,
                        current_local_artifact_kind = $6,
                        current_local_artifact_origin = $9
                   FROM pre
                  WHERE s.id = pre.id
                  RETURNING s.id,
                            pre.from_lifecycle,
                            pre.active_node_id,
                            FALSE AS clear_marker
             ),
             retired_execution AS (
                 UPDATE sandbox_k8s_executions e
                    SET active = FALSE,
                        state = 'suspended',
                        pod_ip = NULL,
                        terminated_at = COALESCE(e.terminated_at, NOW()),
                        updated_at = NOW()
                   FROM updated_sandbox
                  WHERE e.sandbox_id = updated_sandbox.id
                    AND e.active
                  RETURNING e.sandbox_id
             ),
             reset_port_exposures AS (
                 UPDATE sandbox_port_exposures spe
                    SET apply_state = 'pending',
                        last_applied_node_id = NULL,
                        last_error = NULL,
                        last_bridge_status = NULL,
                        last_applied_bridge_generation = NULL,
                        last_observed_at = NULL,
                        updated_at = NOW()
                   FROM updated_sandbox
                  WHERE spe.sandbox_id = updated_sandbox.id
                    AND spe.desired_state = 'open'
                  RETURNING spe.sandbox_id
             )
             SELECT from_lifecycle, active_node_id, clear_marker
               FROM updated_sandbox"
        ))
    });
    static NO_ACTIVE_EXECUTION_QUERY: LazyLock<String> = LazyLock::new(|| {
        let node_observes = node_observes_sandbox("s", "$4");
        let deleting_snapshot = deleting_snapshot_matches_artifact("s.id", "$5", "$6");
        sql!(format!(
            "WITH pre AS (
                 SELECT s.id,
                        s.lifecycle AS from_lifecycle,
                        s.active_node_id
                   FROM sandboxes s
                  WHERE s.id = $1
                    AND s.lifecycle <> ALL($2)
                    AND s.lifecycle = $3
                    AND (s.active_node_id IS NULL OR s.active_node_id = $4)
                    AND s.active_node_id IS NOT DISTINCT FROM $8
                    AND (s.restore_lease_expires_at IS NULL OR s.restore_lease_expires_at <= NOW())
                    AND NOT EXISTS (
                        SELECT 1
                          FROM sandbox_k8s_executions e
                         WHERE e.sandbox_id = s.id
                           AND e.active
                    )
                    AND (
                        NOT (s.lifecycle = ANY($9))
                        OR s.lifecycle_changed_at <= NOW() - ($10 * INTERVAL '1 second')
                        OR EXISTS (
                            SELECT 1
                              FROM (
                                  SELECT l.state
                                    FROM sandbox_k8s_executions l
                                   WHERE l.sandbox_id = s.id
                                   ORDER BY l.generation DESC
                                   LIMIT 1
                              ) latest
                             WHERE latest.state = 'forgotten'
                        )
                    )
                    AND {node_observes}
                    AND NOT ({deleting_snapshot})
                  FOR UPDATE OF s
             ),
             updated_sandbox AS (
                 UPDATE sandboxes s
                    SET lifecycle = 'suspended',
                        placement = 'unplaced',
                        active_node_id = NULL,
                        command_ready_pending = FALSE,
                        target_node_id = $4,
                        placement_changed_at = NULL,
                        current_local_artifact_id = $5,
                        current_local_artifact_kind = $6,
                        current_local_artifact_origin = $7
                   FROM pre
                  WHERE s.id = pre.id
                  RETURNING s.id,
                            pre.from_lifecycle,
                            pre.active_node_id,
                            FALSE AS clear_marker
             ),
             reset_port_exposures AS (
                 UPDATE sandbox_port_exposures spe
                    SET apply_state = 'pending',
                        last_applied_node_id = NULL,
                        last_error = NULL,
                        last_bridge_status = NULL,
                        last_applied_bridge_generation = NULL,
                        last_observed_at = NULL,
                        updated_at = NOW()
                   FROM updated_sandbox
                  WHERE spe.sandbox_id = updated_sandbox.id
                    AND spe.desired_state = 'open'
                  RETURNING spe.sandbox_id
             )
             SELECT from_lifecycle, active_node_id, clear_marker
               FROM updated_sandbox"
        ))
    });

    if !lock_sandbox_for_node_hold_settlement(&mut *tx, sandbox_id, "suspend_node_held_orphan")
        .await?
    {
        return Ok(None);
    }
    let resolution = match guard {
        NodeHeldOrphanGuard::ActiveExecution {
            pod_name,
            pod_uid,
            pending_pod_lifecycles,
            pending_stale_after,
        } => {
            sqlx::query_as::<_, OrphanResolution>(sqlx::AssertSqlSafe(
                ACTIVE_EXECUTION_QUERY.as_str(),
            ))
            .bind(sandbox_id)
            .bind(stop_lifecycles)
            .bind(expected_lifecycle.as_str())
            .bind(holding_node_id)
            .bind(artifact_id.as_uuid())
            .bind(artifact_kind.as_str())
            .bind(pod_name)
            .bind(pod_uid.map(PodUid::as_str))
            .bind(ArtifactOrigin::Suspend.as_str())
            .bind(pending_pod_lifecycles)
            .bind(pending_stale_after.as_secs_f64())
            .fetch_optional(tx.into_sqlx())
            .await?
        }
        NodeHeldOrphanGuard::NoActiveExecution {
            expected_active_node_id,
            pending_pod_lifecycles,
            pending_stale_after,
        } => {
            sqlx::query_as::<_, OrphanResolution>(sqlx::AssertSqlSafe(
                NO_ACTIVE_EXECUTION_QUERY.as_str(),
            ))
            .bind(sandbox_id)
            .bind(stop_lifecycles)
            .bind(expected_lifecycle.as_str())
            .bind(holding_node_id)
            .bind(artifact_id.as_uuid())
            .bind(artifact_kind.as_str())
            .bind(ArtifactOrigin::Suspend.as_str())
            .bind(expected_active_node_id)
            .bind(pending_pod_lifecycles)
            .bind(pending_stale_after.as_secs_f64())
            .fetch_optional(tx.into_sqlx())
            .await?
        }
    };
    // Retire the warm-pool receipt with the execution, as `WarmPoolStore`
    // requires, so a caller that stops before
    // `finish_node_held_settlement` can't leave it outliving the execution.
    if resolution.is_some() {
        pplx_space_cluster_pool::WarmPoolStore::delete_claimed_slots_for_retired_executions(
            tx,
            &[sandbox_id],
        )
        .await?;
    }
    Ok(resolution)
}

/// Move a node-held execution-less row whose hold cap expired without a
/// completed teardown-suspend to `quarantined`, keeping it pinned to
/// `holding_node_id` (`placement = 'on_node'`, `active_node_id = holding_node_id`).
///
/// Writes an **inference**: requires a `READ COMMITTED` transaction, acquires
/// [`super::lock_orphan_observation`] and then locks the `sandboxes` row
/// `FOR UPDATE` in a separate statement before checking the guard on a fresh
/// statement snapshot. Unlike [`super::quarantine_orphan`] — which clears
/// `active_node_id` because no node reports the sandbox — `holding_node_id`
/// still reports a local copy in `sandbox_observed_states` that may contain
/// writes newer than any remote snapshot. Keeping `active_node_id` on
/// `holding_node_id` preserves
/// [`pplx_space_sandbox_residency::active_resident_predicate`] so node
/// termination refuses to destroy those bytes, and omits the snapshot
/// eligibility negation so an older snapshot never suppresses quarantine or
/// silently rolls back newer local writes.
pub async fn quarantine_node_held_orphan<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    stop_lifecycles: &[&str],
    expected_lifecycle: SandboxLifecycle,
    holding_node_id: NodeId,
    guard: NodeHeldOrphanGuard<'_>,
) -> Result<Option<OrphanResolution>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    static ACTIVE_EXECUTION_QUERY: LazyLock<String> = LazyLock::new(|| {
        let node_observes = node_observes_sandbox("s", "$4");
        sql!(format!(
            "WITH pre AS (
                 SELECT s.id,
                        s.lifecycle AS from_lifecycle,
                        s.active_node_id
                   FROM sandboxes s
                   JOIN sandbox_k8s_executions e
                     ON e.sandbox_id = s.id
                    AND e.active
                    AND e.pod_name = $5
                    AND NULLIF(BTRIM(e.pod_uid), '') IS NOT DISTINCT FROM $6
                  WHERE s.id = $1
                    AND s.lifecycle <> ALL($2)
                    AND s.lifecycle = $3
                    AND (s.active_node_id IS NULL OR s.active_node_id = $4)
                    AND (s.restore_lease_expires_at IS NULL OR s.restore_lease_expires_at <= NOW())
                    AND (
                        (
                            NOT (s.lifecycle = ANY($7))
                            AND (
                                e.state NOT IN ('creating', 'recovering')
                                OR e.updated_at <= NOW() - ($8 * INTERVAL '1 second')
                            )
                        )
                        OR (
                            s.lifecycle = ANY($7)
                            AND e.updated_at <= NOW() - ($8 * INTERVAL '1 second')
                        )
                    )
                    AND {node_observes}
                  FOR UPDATE OF s, e
             ),
             updated_sandbox AS (
                 UPDATE sandboxes s
                    SET lifecycle = 'quarantined',
                        placement = 'on_node',
                        active_node_id = $4,
                        command_ready_pending = FALSE,
                        target_node_id = NULL,
                        placement_changed_at = CASE
                            WHEN pre.active_node_id IS DISTINCT FROM $4
                              OR s.placement_changed_at IS NULL
                            THEN NOW()
                            ELSE s.placement_changed_at
                        END
                   FROM pre
                  WHERE s.id = pre.id
                  RETURNING s.id,
                            pre.from_lifecycle,
                            pre.active_node_id,
                            FALSE AS clear_marker
             ),
             retired_execution AS (
                 UPDATE sandbox_k8s_executions e
                    SET active = FALSE,
                        state = 'quarantined',
                        pod_ip = NULL,
                        terminated_at = COALESCE(e.terminated_at, NOW()),
                        updated_at = NOW()
                   FROM updated_sandbox
                  WHERE e.sandbox_id = updated_sandbox.id
                    AND e.active
                  RETURNING e.sandbox_id
             ),
             reset_port_exposures AS (
                 UPDATE sandbox_port_exposures spe
                    SET apply_state = 'pending',
                        last_applied_node_id = NULL,
                        last_error = NULL,
                        last_bridge_status = NULL,
                        last_applied_bridge_generation = NULL,
                        last_observed_at = NULL,
                        updated_at = NOW()
                   FROM updated_sandbox
                  WHERE spe.sandbox_id = updated_sandbox.id
                    AND spe.desired_state = 'open'
                  RETURNING spe.sandbox_id
             )
             SELECT from_lifecycle, active_node_id, clear_marker
               FROM updated_sandbox"
        ))
    });
    static NO_ACTIVE_EXECUTION_QUERY: LazyLock<String> = LazyLock::new(|| {
        let node_observes = node_observes_sandbox("s", "$4");
        sql!(format!(
            "WITH pre AS (
                 SELECT s.id,
                        s.lifecycle AS from_lifecycle,
                        s.active_node_id
                   FROM sandboxes s
                  WHERE s.id = $1
                    AND s.lifecycle <> ALL($2)
                    AND s.lifecycle = $3
                    AND (s.active_node_id IS NULL OR s.active_node_id = $4)
                    AND s.active_node_id IS NOT DISTINCT FROM $5
                    AND (s.restore_lease_expires_at IS NULL OR s.restore_lease_expires_at <= NOW())
                    AND NOT EXISTS (
                        SELECT 1
                          FROM sandbox_k8s_executions e
                         WHERE e.sandbox_id = s.id
                           AND e.active
                    )
                    AND (
                        NOT (s.lifecycle = ANY($6))
                        OR s.lifecycle_changed_at <= NOW() - ($7 * INTERVAL '1 second')
                        OR EXISTS (
                            SELECT 1
                              FROM (
                                  SELECT l.state
                                    FROM sandbox_k8s_executions l
                                   WHERE l.sandbox_id = s.id
                                   ORDER BY l.generation DESC
                                   LIMIT 1
                              ) latest
                             WHERE latest.state = 'forgotten'
                        )
                    )
                    AND {node_observes}
                  FOR UPDATE OF s
             ),
             updated_sandbox AS (
                 UPDATE sandboxes s
                    SET lifecycle = 'quarantined',
                        placement = 'on_node',
                        active_node_id = $4,
                        command_ready_pending = FALSE,
                        target_node_id = NULL,
                        placement_changed_at = CASE
                            WHEN pre.active_node_id IS DISTINCT FROM $4
                              OR s.placement_changed_at IS NULL
                            THEN NOW()
                            ELSE s.placement_changed_at
                        END
                   FROM pre
                  WHERE s.id = pre.id
                  RETURNING s.id,
                            pre.from_lifecycle,
                            pre.active_node_id,
                            FALSE AS clear_marker
             ),
             reset_port_exposures AS (
                 UPDATE sandbox_port_exposures spe
                    SET apply_state = 'pending',
                        last_applied_node_id = NULL,
                        last_error = NULL,
                        last_bridge_status = NULL,
                        last_applied_bridge_generation = NULL,
                        last_observed_at = NULL,
                        updated_at = NOW()
                   FROM updated_sandbox
                  WHERE spe.sandbox_id = updated_sandbox.id
                    AND spe.desired_state = 'open'
                  RETURNING spe.sandbox_id
             )
             SELECT from_lifecycle, active_node_id, clear_marker
               FROM updated_sandbox"
        ))
    });

    if !lock_sandbox_for_node_hold_settlement(&mut *tx, sandbox_id, "quarantine_node_held_orphan")
        .await?
    {
        return Ok(None);
    }
    let resolution = match guard {
        NodeHeldOrphanGuard::ActiveExecution {
            pod_name,
            pod_uid,
            pending_pod_lifecycles,
            pending_stale_after,
        } => {
            sqlx::query_as::<_, OrphanResolution>(sqlx::AssertSqlSafe(
                ACTIVE_EXECUTION_QUERY.as_str(),
            ))
            .bind(sandbox_id)
            .bind(stop_lifecycles)
            .bind(expected_lifecycle.as_str())
            .bind(holding_node_id)
            .bind(pod_name)
            .bind(pod_uid.map(PodUid::as_str))
            .bind(pending_pod_lifecycles)
            .bind(pending_stale_after.as_secs_f64())
            .fetch_optional(tx.into_sqlx())
            .await?
        }
        NodeHeldOrphanGuard::NoActiveExecution {
            expected_active_node_id,
            pending_pod_lifecycles,
            pending_stale_after,
        } => {
            sqlx::query_as::<_, OrphanResolution>(sqlx::AssertSqlSafe(
                NO_ACTIVE_EXECUTION_QUERY.as_str(),
            ))
            .bind(sandbox_id)
            .bind(stop_lifecycles)
            .bind(expected_lifecycle.as_str())
            .bind(holding_node_id)
            .bind(expected_active_node_id)
            .bind(pending_pod_lifecycles)
            .bind(pending_stale_after.as_secs_f64())
            .fetch_optional(tx.into_sqlx())
            .await?
        }
    };
    // Retire the warm-pool receipt with the execution, as `WarmPoolStore`
    // requires, so a caller that stops before
    // `finish_node_held_settlement` can't leave it outliving the execution.
    if resolution.is_some() {
        pplx_space_cluster_pool::WarmPoolStore::delete_claimed_slots_for_retired_executions(
            tx,
            &[sandbox_id],
        )
        .await?;
    }
    Ok(resolution)
}
