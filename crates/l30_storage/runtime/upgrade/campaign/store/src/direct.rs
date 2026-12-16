//! Direct-route-aware live-execution evidence reader.
//!
//! Lives in `direct` because [`live_execution_evidence`] joins
//! `sandbox_direct_route_identities` so a sandbox whose Direct route identity
//! disagrees with `sandboxes.active_node_id` resolves to
//! [`LiveExecutionEvidence::Unverified`] rather than treating omission from
//! `active_node_id`'s census as halt proof.

use std::sync::LazyLock;
use std::time::Duration;

use pplx_space_node_model::SubstrateKind;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::SandboxLifecycle;
use pplx_space_sandbox_teardown::observed_states::{
    FACET_SANDBOX_INVENTORY, SANDBOX_GUEST_EXECUTION_KEY, publish_carries_execution,
};
use pplx_space_sql_locator::sql;

use crate::LiveExecutionEvidence;

const KUBERNETES_SUBSTRATE: SubstrateKind = SubstrateKind::Kubernetes;

/// Freshness-gated live execution check for `sandbox_id` on the database clock
/// (`LIVE_CENSUS_MAX_AGE`, `LIVE_PLACEMENT_SETTLE` in production). Returns
/// [`LiveExecutionEvidence::Halted`] on missing/non-live rows, confirmed
/// terminal publishes at/after `GREATEST(lifecycle_changed_at, placement_changed_at)`,
/// retired K8s executions without a live replacement, or omission from a settled
/// fresh census; [`LiveExecutionEvidence::VerifiedLive`] only when both a fresh
/// confirmed publish (matching the active `'running'` K8s `(generation, pod_uid)`
/// at/after `created_at` when applicable) and a fresh reachable census agree.
/// Returns [`LiveExecutionEvidence::Unverified`] when Direct routing
/// (`sandbox_direct_route_identities.current_node_id`) and `sandboxes.active_node_id`
/// disagree on a live row. Takes no lock.
pub async fn live_execution_evidence(
    executor: impl Executor<'_>,
    sandbox_id: uuid::Uuid,
    census_max_age: Duration,
    placement_settle: Duration,
) -> Result<LiveExecutionEvidence, DbError> {
    static LIVE_EVIDENCE: LazyLock<String> = LazyLock::new(|| {
        sql!(format!(
            "SELECT CASE
                        WHEN NOT (s.lifecycle = ANY($5))
                          OR ((direct_route.current_node_id IS NULL OR s.active_node_id IS NULL OR direct_route.current_node_id = s.active_node_id)
                              AND o.sandbox_id IS NOT NULL
                              AND (COALESCE(direct_route.current_node_id, s.active_node_id) IS NULL
                                   OR o.node_id = COALESCE(direct_route.current_node_id, s.active_node_id))
                              AND o.status = ANY($6) AND nfos.observed_payload -> $11 ->> 'status' = o.status
                              AND nfos.observed_at >= GREATEST(s.lifecycle_changed_at, s.placement_changed_at)
                              AND (s.managed_by <> $2 OR cur.id IS NULL OR (nfos.observed_at >= cur.created_at
                                   AND nfos.observed_payload -> $11 = jsonb_build_object('status', o.status, 'execution_generation', cur.generation, 'pod_uid', NULLIF(BTRIM(cur.pod_uid), '')))))
                          OR (s.managed_by = $2 AND ((cur.id IS NOT NULL AND (cur.terminated_at IS NOT NULL OR cur.state = ANY($7)))
                              OR (cur.id IS NULL AND EXISTS (SELECT 1 FROM sandbox_k8s_executions ret
                                  WHERE ret.sandbox_id = s.id AND NOT ret.active AND COALESCE(ret.terminated_at, ret.updated_at) >= s.lifecycle_changed_at))))
                          OR (s.placement = $9 AND s.active_node_id IS NOT NULL
                              AND (direct_route.current_node_id IS NULL OR direct_route.current_node_id = s.active_node_id)
                              AND GREATEST(s.placement_changed_at, COALESCE(cur.created_at, s.placement_changed_at)) < NOW() - make_interval(secs => $4::DOUBLE PRECISION)
                              AND nss_active.reachable IS TRUE AND nss_active.stale_after > NOW()
                              AND nss_active.sandbox_inventory_pruned_at > NOW() - make_interval(secs => $3::DOUBLE PRECISION)
                              AND nss_active.sandbox_inventory_pruned_at >= GREATEST(s.lifecycle_changed_at, s.placement_changed_at, COALESCE(cur.created_at, s.lifecycle_changed_at))
                              AND (o.sandbox_id IS NULL OR o.node_id <> s.active_node_id))
                        THEN 0::int2
                        WHEN (direct_route.current_node_id IS NULL OR s.active_node_id IS NULL OR direct_route.current_node_id = s.active_node_id)
                         AND o.sandbox_id IS NOT NULL
                         AND (COALESCE(direct_route.current_node_id, s.active_node_id) IS NULL
                              OR o.node_id = COALESCE(direct_route.current_node_id, s.active_node_id))
                         AND o.missing_publish_count = 0 AND o.status = ANY($5) AND {}
                         AND nfos.observed_at >= GREATEST(s.lifecycle_changed_at, s.placement_changed_at) AND nfos.observed_at > NOW() - make_interval(secs => $3::DOUBLE PRECISION)
                         AND nss_obs.reachable IS TRUE AND nss_obs.stale_after > NOW()
                         AND nss_obs.sandbox_inventory_pruned_at > NOW() - make_interval(secs => $3::DOUBLE PRECISION)
                         AND ((s.managed_by <> $2 AND nfos.observed_payload -> $11 = jsonb_build_object('status', o.status))
                              OR (s.managed_by = $2 AND cur.id IS NOT NULL AND cur.state = $8 AND cur.terminated_at IS NULL
                                  AND cur.pod_materialized_at IS NOT NULL AND NULLIF(BTRIM(cur.pod_uid), '') IS NOT NULL AND nfos.observed_at >= cur.created_at
                                  AND nfos.observed_payload -> $11 = jsonb_build_object('status', o.status, 'execution_generation', cur.generation, 'pod_uid', NULLIF(BTRIM(cur.pod_uid), ''))))
                        THEN 2::int2 ELSE 1::int2 END
             FROM sandboxes s
             LEFT JOIN sandbox_direct_route_identities direct_route ON direct_route.sandbox_id = s.id
             LEFT JOIN sandbox_observed_states o ON o.sandbox_id = s.id
             LEFT JOIN node_status_snapshots nss_active ON nss_active.node_id = s.active_node_id
             LEFT JOIN node_status_snapshots nss_obs ON nss_obs.node_id = o.node_id
             LEFT JOIN sandbox_k8s_executions cur ON s.managed_by = $2 AND cur.sandbox_id = s.id AND cur.active
             LEFT JOIN node_facet_observed_status nfos ON nfos.node_id = o.node_id AND nfos.facet = $10 AND nfos.element = s.id::text
             WHERE s.id = $1",
            publish_carries_execution("o")
        ))
    });
    use SandboxLifecycle::{Failed, Paused, Started, Stopped};
    let live_lc = [Started.as_str(), Paused.as_str()];
    let halted_obs = [Stopped.as_str(), Failed.as_str(), "deleted"];
    let halted_k8s = [Stopped.as_str(), Failed.as_str(), "replaced", "forgotten"];
    let q = sqlx::query_scalar::<_, i16>(sqlx::AssertSqlSafe(LIVE_EVIDENCE.as_str()));
    let q = q
        .bind(sandbox_id)
        .bind(KUBERNETES_SUBSTRATE)
        .bind(census_max_age.as_secs_f64())
        .bind(placement_settle.as_secs_f64());
    let q = q
        .bind(&live_lc[..])
        .bind(&halted_obs[..])
        .bind(&halted_k8s[..])
        .bind("running")
        .bind("on_node");
    let code = q
        .bind(FACET_SANDBOX_INVENTORY)
        .bind(SANDBOX_GUEST_EXECUTION_KEY)
        .fetch_optional(executor.into_sqlx())
        .await?;
    Ok(match code {
        Some(2) => LiveExecutionEvidence::VerifiedLive,
        Some(1) => LiveExecutionEvidence::Unverified,
        _ => LiveExecutionEvidence::Halted,
    })
}

#[cfg(test)]
mod tests;
