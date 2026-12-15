//! Direct-substrate reads for execution-less sandboxes that a worker node
//! still reports in `sandbox_observed_states`.
//!
//! Lives under [`super`] so `pattern_ratchet.direct_tables` permits joining
//! `node_direct`, `sandbox_direct_route_identities`, and
//! `sandbox_direct_route_provenance`.

use std::sync::LazyLock;
use std::time::Duration;

use pplx_space_accounts::NodeId;
use pplx_space_node_model::SubstrateKind;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_sandbox_residency::node_observes_sandbox;
use pplx_space_sql_locator::sql;

#[cfg(test)]
mod tests;

/// One Direct-managed sandbox row without a live `active_node_id` worker that
/// a node still reports in `sandbox_observed_states`.
#[derive(Debug, Clone, PartialEq, sqlx::FromRow)]
pub struct NodeHeldDirectCandidateRow {
    pub sandbox_id: SandboxId,
    pub lifecycle: SandboxLifecycle,
    pub lifecycle_age_secs: f64,
    pub holding_node_id: NodeId,
    pub active_node_id: Option<NodeId>,
    pub execution_generation: Option<i64>,
    pub route_generation: Option<i64>,
    pub route_execution_generation: Option<i64>,
}

/// Keyset page of Direct-managed rows without a live `node_direct` worker at
/// `active_node_id` that a node still reports in `sandbox_observed_states`
/// (`after = None` starts at the first [`SandboxId`]).
pub async fn list_candidates_after(
    executor: impl Executor<'_>,
    live_lifecycles: &[&str],
    pending_lifecycles: &[&str],
    pending_stale_after: Duration,
    after: Option<SandboxId>,
    limit: i64,
) -> Result<Vec<NodeHeldDirectCandidateRow>, DbError> {
    let stale_secs = pending_stale_after.as_secs_f64();
    Ok(sqlx::query_as::<_, NodeHeldDirectCandidateRow>(sql!(
        "SELECT s.id AS sandbox_id,
                s.lifecycle,
                GREATEST(
                    EXTRACT(EPOCH FROM (NOW() - s.lifecycle_changed_at))::DOUBLE PRECISION,
                    0.0
                ) AS lifecycle_age_secs,
                sos.node_id AS holding_node_id,
                s.active_node_id,
                GREATEST(route.execution_generation, prov.last_execution_generation)
                    AS execution_generation,
                route.route_generation,
                route.execution_generation AS route_execution_generation
           FROM sandboxes s
           JOIN sandbox_observed_states sos
             ON sos.sandbox_id = s.id
            AND (s.active_node_id IS NULL OR sos.node_id = s.active_node_id)
           LEFT JOIN sandbox_direct_route_identities route
             ON route.sandbox_id = s.id
           LEFT JOIN sandbox_direct_route_provenance prov
             ON prov.sandbox_id = s.id
          WHERE s.managed_by = $1
            AND (s.restore_lease_expires_at IS NULL OR s.restore_lease_expires_at <= NOW())
            AND (
                s.lifecycle = ANY($2)
                OR (
                    s.lifecycle = ANY($3)
                    AND s.lifecycle_changed_at <= NOW() - ($4 * INTERVAL '1 second')
                )
            )
            AND NOT EXISTS (
                SELECT 1
                  FROM nodes n
                  JOIN node_direct nd ON nd.node_id = n.id
                 WHERE n.id = s.active_node_id
                   AND n.managed_by = $1
                   AND n.role = 'worker'
                   AND nd.deleted_at IS NULL
            )
            AND ($5::UUID IS NULL OR s.id > $5)
          ORDER BY s.id ASC
          LIMIT $6"
    ))
    .bind(SubstrateKind::Space)
    .bind(live_lifecycles)
    .bind(pending_lifecycles)
    .bind(stale_secs)
    .bind(after)
    .bind(limit)
    .fetch_all(executor.into_sqlx())
    .await?)
}

/// Current lifecycle, placement, and restore-lease snapshot of a Direct-managed
/// row still observed by `holding_node_id`.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct CurrentDirectNodeHeldState {
    pub lifecycle: SandboxLifecycle,
    pub active_node_id: Option<NodeId>,
    pub restore_lease_live: bool,
}

/// Re-reads `sandbox_id` when it is still Direct-managed and observed by
/// `holding_node_id` in `sandbox_observed_states`; `None` when it moved on or
/// is no longer observed by that node.
pub async fn current_state(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    holding_node_id: NodeId,
) -> Result<Option<CurrentDirectNodeHeldState>, DbError> {
    static QUERY: LazyLock<String> = LazyLock::new(|| {
        let node_observes = node_observes_sandbox("s", "$2");
        sql!(format!(
            "SELECT s.lifecycle,
                    s.active_node_id,
                    (s.restore_lease_expires_at IS NOT NULL AND s.restore_lease_expires_at > NOW())
                        AS restore_lease_live
               FROM sandboxes s
              WHERE s.id = $1
                AND s.managed_by = $3
                AND {node_observes}"
        ))
    });

    Ok(
        sqlx::query_as::<_, CurrentDirectNodeHeldState>(sqlx::AssertSqlSafe(QUERY.as_str()))
            .bind(sandbox_id)
            .bind(holding_node_id)
            .bind(SubstrateKind::Space)
            .fetch_optional(executor.into_sqlx())
            .await?,
    )
}
