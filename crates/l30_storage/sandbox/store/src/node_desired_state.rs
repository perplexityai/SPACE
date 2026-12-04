//! The desired state a node reads back for the sandboxes it holds local state
//! for.

use std::collections::BTreeMap;

use pplx_space_accounts::NodeId;
use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
use pplx_space_postgres_pool::Executor;
use pplx_space_sandbox_model::{ExecutionGeneration, SandboxId, SandboxLifecycle};
use pplx_space_sandbox_portability::execution_supersession::{
    ExecutionSupersessionRow, execution_generation_superseded,
    execution_generation_superseded_by_newer,
};
use pplx_space_sql_locator::sql;
use sqlx::FromRow;
use sqlx::types::Json;

use crate::SandboxStoreError;

/// One row per requested id that exists. The desired-state payload
/// columns are conditionally projected: populated only when the row is
/// assigned to the querying node, NULL otherwise — rows that exist but
/// live elsewhere are fetched solely for the exists/deleted partition,
/// and shipping their jsonb policy fleet-wide would multiply the result
/// bytes ~30x for data the handler discards.
#[derive(Debug, Clone)]
pub struct SandboxDesiredStateRow {
    pub sandbox_id: SandboxId,
    pub assigned_here: bool,
    pub snapshots_enabled_desired: Option<bool>,
    pub auto_lifecycle_json: Option<AutoLifecyclePolicy>,
}

/// [`SandboxDesiredStateRow`] as Postgres returns it: the policy still
/// wrapped for decoding.
#[derive(FromRow)]
struct DesiredStateRow {
    sandbox_id: SandboxId,
    assigned_here: bool,
    snapshots_enabled_desired: Option<bool>,
    auto_lifecycle_json: Option<Json<AutoLifecyclePolicy>>,
}

impl From<DesiredStateRow> for SandboxDesiredStateRow {
    fn from(row: DesiredStateRow) -> Self {
        Self {
            sandbox_id: row.sandbox_id,
            assigned_here: row.assigned_here,
            snapshots_enabled_desired: row.snapshots_enabled_desired,
            auto_lifecycle_json: row.auto_lifecycle_json.map(|json| json.0),
        }
    }
}

/// Every one of `sandbox_ids` that has a `sandboxes` row, whichever node it is
/// on, with its desired state when it is active on `node_id`. Deliberately
/// unfiltered by node, so one consistent read partitions the requested ids
/// into assigned-here, exists-elsewhere or unplaced, and absent (no row at
/// all).
pub async fn partition(
    executor: impl Executor<'_>,
    sandbox_ids: &[SandboxId],
    node_id: NodeId,
) -> Result<Vec<SandboxDesiredStateRow>, SandboxStoreError> {
    Ok(sqlx::query_as::<_, DesiredStateRow>(sql!(
        "SELECT id AS sandbox_id,
                    (active_node_id = $2) IS TRUE AS assigned_here,
                    CASE WHEN active_node_id = $2
                         THEN snapshots_enabled_desired END AS snapshots_enabled_desired,
                    CASE WHEN active_node_id = $2
                         THEN auto_lifecycle_json END AS auto_lifecycle_json
             FROM sandboxes
             WHERE id = ANY($1)"
    ))
    .bind(sandbox_ids)
    .bind(node_id)
    .fetch_all(executor.into_sqlx())
    .await?
    .into_iter()
    .map(SandboxDesiredStateRow::from)
    .collect())
}

/// Subset of `sandbox_ids` whose local `created` or unmarked `restoring`
/// record is provably not placed on `node_id` and has no live placement
/// transition that could claim it here.
///
/// Excludes any sandbox that:
/// - has `active_node_id = node_id` or `target_node_id = node_id` (the
///   suspended-execution reaper clears `active_node_id` while preserving
///   `target_node_id` so unplaced sandboxes are not misread as having left),
/// - is not in a settled lifecycle
///   ([`SandboxLifecycle::SETTLED_FOR_UNPLACED_LOCAL_EVICTION_SQL`]; allow-list
///   so `created` and in-flight transitions like `creating`, `starting`,
///   `restoring`, and `resuming` default to keep),
/// - holds a restore lease (`restore_lease_token` or
///   `restore_lease_expires_at` non-NULL),
/// - has an active `sandbox_k8s_executions` row whose `k8s_node_name` is
///   NULL/blank, does not resolve in `node_k8s`, or resolves to `node_id`.
///
/// Callers must also exclude warm-pool-reserved ids before calling or
/// returning results.
pub async fn not_placed_here_never_ran(
    executor: impl Executor<'_>,
    sandbox_ids: &[SandboxId],
    node_id: NodeId,
) -> Result<Vec<SandboxId>, SandboxStoreError> {
    if sandbox_ids.is_empty() {
        return Ok(Vec::new());
    }
    Ok(sqlx::query_scalar::<_, SandboxId>(sql!(
        "SELECT s.id
           FROM sandboxes s
          WHERE s.id = ANY($1)
            AND s.active_node_id IS DISTINCT FROM $2
            AND s.target_node_id IS DISTINCT FROM $2
            AND LOWER(BTRIM(s.lifecycle)) = ANY($3::text[])
            AND s.restore_lease_token IS NULL
            AND s.restore_lease_expires_at IS NULL
            AND NOT EXISTS (
                SELECT 1
                  FROM sandbox_k8s_executions e
                  LEFT JOIN node_k8s nk ON nk.k8s_node_name = e.k8s_node_name
                 WHERE e.sandbox_id = s.id
                   AND e.active
                   AND (
                       NULLIF(BTRIM(e.k8s_node_name), '') IS NULL
                       OR nk.node_id IS NULL
                       OR nk.node_id = $2
                   )
            )"
    ))
    .bind(sandbox_ids)
    .bind(node_id)
    .bind(SandboxLifecycle::SETTLED_FOR_UNPLACED_LOCAL_EVICTION_SQL)
    .fetch_all(executor.into_sqlx())
    .await?)
}

#[derive(FromRow)]
struct SupersededCandidateExecutionRow {
    sandbox_id: SandboxId,
    candidate_generation: i64,
    generation: i64,
    active: bool,
    replaced: bool,
    materialized: bool,
    has_node_name: bool,
    recorded_on_node: bool,
}

/// Subset of `(sandbox_id, generation)` candidates whose local `started` or
/// `paused` runtime is provably superseded on `node_id`:
/// - execution `(sandbox_id, generation)` is recorded in
///   `sandbox_k8s_executions` on `node_id`'s `node_k8s.k8s_node_name`,
/// - that execution is retired (`active = FALSE`; retirement is terminal),
/// - both [`execution_generation_superseded`] and
///   [`execution_generation_superseded_by_newer`] hold for `generation`:
///   `BeginArtifactBackup`'s generation fence refuses this generation AND a
///   strictly newer generation is active and has materialized a pod (a failed,
///   creating/unmaterialized, or replaced attempt without a newer active
///   materialized generation keeps the old VM), and
/// - that strictly newer active materialized generation is recorded on a
///   different node (non-empty `k8s_node_name` not mapped to `node_id`; a
///   same-node generation that may be restoring from local state or an
///   empty/unknown node name does not qualify).
pub async fn superseded_executions(
    executor: impl Executor<'_>,
    candidates: &[(SandboxId, ExecutionGeneration)],
    node_id: NodeId,
) -> Result<Vec<(SandboxId, ExecutionGeneration)>, SandboxStoreError> {
    if candidates.is_empty() {
        return Ok(Vec::new());
    }
    let candidate_ids: Vec<SandboxId> = candidates.iter().map(|(id, _)| *id).collect();
    let candidate_generations: Vec<i64> = candidates.iter().map(|(_, g)| g.get()).collect();

    let rows = sqlx::query_as::<_, SupersededCandidateExecutionRow>(sql!(
        "WITH candidates(sandbox_id, candidate_generation) AS (
             SELECT * FROM UNNEST($1::uuid[], $2::bigint[])
         )
         SELECT e.sandbox_id,
                c.candidate_generation,
                e.generation,
                e.active,
                (e.state = 'replaced') AS replaced,
                (e.pod_materialized_at IS NOT NULL
                    OR NULLIF(BTRIM(e.pod_uid), '') IS NOT NULL) AS materialized,
                (NULLIF(BTRIM(e.k8s_node_name), '') IS NOT NULL) AS has_node_name,
                EXISTS (
                    SELECT 1
                      FROM node_k8s nk
                     WHERE nk.node_id = $3
                       AND NULLIF(BTRIM(e.k8s_node_name), '') IS NOT NULL
                       AND nk.k8s_node_name = e.k8s_node_name
                ) AS recorded_on_node
           FROM candidates c
           JOIN sandbox_k8s_executions e
             ON e.sandbox_id = c.sandbox_id
            AND e.generation >= c.candidate_generation"
    ))
    .bind(&candidate_ids)
    .bind(&candidate_generations)
    .bind(node_id)
    .fetch_all(executor.into_sqlx())
    .await?;

    let mut by_candidate: BTreeMap<(SandboxId, i64), Vec<SupersededCandidateExecutionRow>> =
        BTreeMap::new();
    for row in rows {
        by_candidate
            .entry((row.sandbox_id, row.candidate_generation))
            .or_default()
            .push(row);
    }

    let mut superseded = Vec::new();
    for &(sandbox_id, generation) in candidates {
        let Some(candidate_rows) = by_candidate.get(&(sandbox_id, generation.get())) else {
            continue;
        };
        let Some(own_row) = candidate_rows
            .iter()
            .find(|row| row.generation == generation.get())
        else {
            continue;
        };
        if !own_row.recorded_on_node || own_row.active {
            continue;
        }
        let supersession_rows: Vec<ExecutionSupersessionRow> = candidate_rows
            .iter()
            .map(|row| ExecutionSupersessionRow {
                generation: row.generation,
                active: row.active,
                replaced: row.replaced,
                materialized: row.materialized,
            })
            .collect();
        let newer_active_materialized_on_other_node = candidate_rows.iter().any(|row| {
            row.generation > generation.get()
                && row.active
                && row.materialized
                && row.has_node_name
                && !row.recorded_on_node
        });
        if execution_generation_superseded(&supersession_rows, generation.get())
            && execution_generation_superseded_by_newer(&supersession_rows, generation.get())
            && newer_active_materialized_on_other_node
        {
            superseded.push((sandbox_id, generation));
        }
    }
    Ok(superseded)
}

#[cfg(test)]
mod tests;
