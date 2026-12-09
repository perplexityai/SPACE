//! External public/admin operation fences, live-execution freshness checks,
//! and Kubernetes stopped-execution ownership checks for sandbox runtime
//! upgrade campaigns.

use std::sync::LazyLock;
use std::time::Duration;

use pplx_space_k8s_ids::PodUid;
use pplx_space_node_model::{NodeDrainMode, NodeDrainPhase, SubstrateKind};
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_public_api::{OperationKind, OperationState, OperationTargetType, PublicSandboxId};
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_sandbox_teardown::observed_states::{
    FACET_SANDBOX_INVENTORY, SANDBOX_GUEST_EXECUTION_KEY, publish_carries_execution,
};
use pplx_space_snapshot_model::{ArtifactKind, ArtifactOrigin, SnapshotKind, SnapshotState};
use pplx_space_sql_locator::sql;

const KUBERNETES_SUBSTRATE: SubstrateKind = SubstrateKind::Kubernetes;

/// Maximum age of a node's accepted census (`sandbox_inventory_pruned_at`) and
/// confirmed guest publish (`node_facet_observed_status.observed_at`) for
/// [`live_execution_evidence`] (`CENSUS_INVENTORY_MAX_AGE`).
pub const LIVE_CENSUS_MAX_AGE: Duration = Duration::from_mins(5);

/// Minimum age of `sandboxes.placement_changed_at` before
/// [`live_execution_evidence`] treats census omission as halt proof
/// (`CENSUS_PLACEMENT_SETTLE`).
pub const LIVE_PLACEMENT_SETTLE: Duration = Duration::from_mins(10);

const _: () = assert!(LIVE_CENSUS_MAX_AGE.as_secs() <= LIVE_PLACEMENT_SETTLE.as_secs());

/// Status of external public or admin sandbox operations matching a fence query.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExternalOperation {
    /// No matching `queued`, `running`, or post-`since` `succeeded` operation exists.
    None,
    /// At least one matching operation is `queued`/`running` with none `succeeded` since `since`.
    InFlight,
    /// At least one matching operation `succeeded` at or after `since`.
    Succeeded,
}

/// Freshness-gated execution evidence for a `started`/`paused` sandbox before a
/// `sandbox_force_restarts` campaign stops and restarts it, complementing
/// [`external_stop_since`] when operation GC pruned an expired stop receipt.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LiveExecutionEvidence {
    /// Fresh worker census and confirmed publish verify a live `started`/`paused` guest.
    VerifiedLive,
    /// No halt proof exists, while census or publish freshness is missing or stale.
    Unverified,
    /// Left `started`/`paused`, published a terminal state, retired its K8s execution, or is absent from settled census.
    Halted,
}

// Each `public_operations` probe constrains `(org_id, target_type, target_id,
// kind, state)` with literal `target_type`, `kind`, and `state` values (built
// once from the closed Rust enums) and no cross-state `OR`, so PostgreSQL's
// planner sees the exact enum values against MCV statistics and keeps
// `idx_public_operations_target_kind_state_settled` under both
// `force_custom_plan` and `force_generic_plan` even on sandboxes with thousands
// of finished non-lifecycle operations.
pub(crate) static EXTERNAL_STOP_SINCE_SQL: LazyLock<String> = LazyLock::new(|| {
    use OperationKind::{
        DeleteSandbox as Del, KillSandbox as Kill, RestoreSandbox as Res, RollbackSandbox as Roll,
        StartSandbox as Start, StopSandbox as Stop, WakeSandbox as Wake,
    };
    let target = OperationTargetType::Sandbox.as_str();
    let queued = OperationState::Queued.as_str();
    let running = OperationState::Running.as_str();
    let ok = OperationState::Succeeded.as_str();
    let (stop, kill, del, roll) = (Stop.as_str(), Kill.as_str(), Del.as_str(), Roll.as_str());
    let (start, wake, res) = (Start.as_str(), Wake.as_str(), Res.as_str());
    sql!(format!(
        "SELECT CASE
                    WHEN s.last_external_stopped_at >= $4
                      OR (s.last_external_stopped_at IS NOT NULL
                          AND s.last_external_stopped_at >= $3
                          AND (s.last_external_activated_at IS NULL
                               OR s.last_external_activated_at <= s.last_external_stopped_at)
                          AND NOT (s.last_external_activated_at IS NULL
                                   AND EXISTS (
                                       SELECT 1 FROM public_operations act
                                       WHERE act.org_id = s.org_id
                                         AND act.target_type = '{target}'
                                         AND act.target_id = $2
                                         AND act.kind IN ('{start}', '{wake}', '{res}', '{roll}')
                                         AND act.state = '{ok}'
                                         AND COALESCE(act.completed_at, act.requested_at) >= $3
                                         AND COALESCE(act.completed_at, act.requested_at) > s.last_external_stopped_at
                                         AND ((act.kind IN ('{start}', '{wake}', '{res}')
                                               AND NOT COALESCE(act.result_json #> '{{controller_response,already_completed}}' = 'true'::jsonb, FALSE))
                                              OR (act.kind = '{roll}'
                                                  AND COALESCE(act.payload_json #> '{{rollback,auto_restart}}' = 'true'::jsonb, FALSE)))
                                   )))
                      OR EXISTS (
                          SELECT 1 FROM public_operations p
                          WHERE p.org_id = s.org_id
                            AND p.target_type = '{target}'
                            AND p.target_id = $2
                            AND p.kind = '{del}'
                            AND p.state = '{ok}'
                            AND COALESCE(p.completed_at, p.requested_at) >= LEAST($3, $4)
                            AND (COALESCE(p.completed_at, p.requested_at) >= $4
                                 OR (COALESCE(p.completed_at, p.requested_at) >= $3
                                     AND NOT COALESCE(p.result_json #> '{{controller_response,already_completed}}' = 'true'::jsonb, FALSE)
                                     AND (s.last_external_activated_at IS NULL
                                          OR s.last_external_activated_at <= COALESCE(p.completed_at, p.requested_at))
                                     AND NOT EXISTS (
                                         SELECT 1 FROM public_operations act
                                         WHERE act.org_id = s.org_id
                                           AND act.target_type = '{target}'
                                           AND act.target_id = $2
                                           AND act.kind IN ('{start}', '{wake}', '{res}', '{roll}')
                                           AND act.state = '{ok}'
                                           AND COALESCE(act.completed_at, act.requested_at) >= COALESCE(p.completed_at, p.requested_at)
                                           AND (COALESCE(act.completed_at, act.requested_at), act.operation_id) > (COALESCE(p.completed_at, p.requested_at), p.operation_id)
                                           AND ((act.kind IN ('{start}', '{wake}', '{res}')
                                                 AND NOT COALESCE(act.result_json #> '{{controller_response,already_completed}}' = 'true'::jsonb, FALSE))
                                                OR (act.kind = '{roll}'
                                                    AND COALESCE(act.payload_json #> '{{rollback,auto_restart}}' = 'true'::jsonb, FALSE)))
                                     )))
                      )
                      OR (s.last_external_stopped_at IS NULL
                          AND EXISTS (
                              SELECT 1 FROM public_operations p
                              WHERE p.org_id = s.org_id
                                AND p.target_type = '{target}'
                                AND p.target_id = $2
                                AND p.kind IN ('{stop}', '{kill}', '{roll}')
                                AND p.state = '{ok}'
                                AND COALESCE(p.completed_at, p.requested_at) >= LEAST($3, $4)
                                AND (COALESCE(p.completed_at, p.requested_at) >= $4
                                     OR (COALESCE(p.completed_at, p.requested_at) >= $3
                                         AND ((p.kind IN ('{stop}', '{kill}')
                                               AND NOT COALESCE(p.result_json #> '{{controller_response,already_completed}}' = 'true'::jsonb, FALSE))
                                              OR (p.kind = '{roll}'
                                                  AND NOT COALESCE(p.payload_json #> '{{rollback,auto_restart}}' = 'true'::jsonb, FALSE)))
                                         AND (s.last_external_activated_at IS NULL
                                              OR s.last_external_activated_at <= COALESCE(p.completed_at, p.requested_at))
                                         AND NOT EXISTS (
                                             SELECT 1 FROM public_operations act
                                             WHERE act.org_id = s.org_id
                                               AND act.target_type = '{target}'
                                               AND act.target_id = $2
                                               AND act.kind IN ('{start}', '{wake}', '{res}', '{roll}')
                                               AND act.state = '{ok}'
                                               AND COALESCE(act.completed_at, act.requested_at) >= COALESCE(p.completed_at, p.requested_at)
                                               AND (COALESCE(act.completed_at, act.requested_at), act.operation_id) > (COALESCE(p.completed_at, p.requested_at), p.operation_id)
                                               AND ((act.kind IN ('{start}', '{wake}', '{res}')
                                                     AND NOT COALESCE(act.result_json #> '{{controller_response,already_completed}}' = 'true'::jsonb, FALSE))
                                                    OR (act.kind = '{roll}'
                                                        AND COALESCE(act.payload_json #> '{{rollback,auto_restart}}' = 'true'::jsonb, FALSE)))
                                         )))
                          ))
                    THEN 2::int2
                    WHEN EXISTS (
                        SELECT 1 FROM public_operations p
                        WHERE p.org_id = s.org_id
                          AND p.target_type = '{target}'
                          AND p.target_id = $2
                          AND p.kind IN ('{stop}', '{kill}', '{del}', '{roll}')
                          AND p.state IN ('{queued}', '{running}')
                    )
                    THEN 1::int2
                    ELSE 0::int2
                END
         FROM sandboxes s
         WHERE s.id = $1"
    ))
});

pub(crate) static EXTERNAL_ACTIVATION_SINCE_SQL: LazyLock<String> = LazyLock::new(|| {
    use OperationKind::{
        RestoreSandbox as Res, RollbackSandbox as Roll, StartSandbox as Start, WakeSandbox as Wake,
    };
    let target = OperationTargetType::Sandbox.as_str();
    let queued = OperationState::Queued.as_str();
    let running = OperationState::Running.as_str();
    let ok = OperationState::Succeeded.as_str();
    let (start, wake, res, roll) = (Start.as_str(), Wake.as_str(), Res.as_str(), Roll.as_str());
    let fallback_probes = [start, wake, res, roll]
        .into_iter()
        .map(|kind| {
            let kind_filter = if kind == roll {
                " AND COALESCE(p.payload_json #> '{rollback,auto_restart}' = 'true'::jsonb, FALSE)"
            } else {
                ""
            };
            format!(
                "(SELECT 1 FROM public_operations p \
                  WHERE p.org_id = s.org_id \
                    AND p.target_type = '{target}' \
                    AND p.target_id = $2 \
                    AND p.kind = '{kind}' \
                    AND p.state = '{ok}' \
                    AND COALESCE(p.completed_at, p.requested_at) >= $3 \
                    AND (p.requested_at >= $3 \
                         OR NOT COALESCE(p.result_json #> '{{controller_response,already_completed}}' = 'true'::jsonb, FALSE)){kind_filter} \
                  ORDER BY COALESCE(p.completed_at, p.requested_at) DESC \
                  LIMIT 1) IS NOT NULL"
            )
        })
        .collect::<Vec<_>>()
        .join(" OR ");
    sql!(format!(
        "SELECT CASE
                    WHEN s.last_external_activated_at >= $3
                      OR (s.last_external_activated_at IS NULL
                          AND ({fallback_probes}))
                    THEN 2::int2
                    WHEN EXISTS (
                        SELECT 1 FROM public_operations p
                        WHERE p.org_id = s.org_id
                          AND p.target_type = '{target}'
                          AND p.target_id = $2
                          AND p.kind IN ('{start}', '{wake}', '{res}', '{roll}')
                          AND p.state IN ('{queued}', '{running}')
                    )
                    THEN 1::int2
                    ELSE 0::int2
                END
         FROM sandboxes s
         WHERE s.id = $1"
    ))
});

/// Status of external public/admin stop, kill, delete, or rollback operations
/// targeting `sandbox_id` across `(initiated_at, dispatched_at)`: checks
/// `sandboxes.last_external_stopped_at` on `sandboxes_pkey` (`>= dispatched_at`,
/// or in `[initiated_at, dispatched_at)` with no newer external activation) so
/// expired `public_operations` receipts aren't required once stamped, plus
/// bounded `idx_public_operations_target_kind_state_settled` probes for
/// `queued`/`running` operations (`InFlight`), `succeeded` `delete_sandbox`
/// receipts, and mixed-version rollout fallback when
/// `sandboxes.last_external_stopped_at IS NULL`. Takes no lock.
pub async fn external_stop_since(
    executor: impl Executor<'_>,
    sandbox_id: uuid::Uuid,
    initiated_at: time::OffsetDateTime,
    dispatched_at: time::OffsetDateTime,
) -> Result<ExternalOperation, DbError> {
    let target_id = PublicSandboxId::from(SandboxId::from_uuid(sandbox_id)).to_string();
    let code = sqlx::query_scalar::<_, i16>(sqlx::AssertSqlSafe(EXTERNAL_STOP_SINCE_SQL.as_str()))
        .bind(sandbox_id)
        .bind(target_id)
        .bind(initiated_at)
        .bind(dispatched_at)
        .fetch_optional(executor.into_sqlx())
        .await?;
    Ok(match code {
        Some(2) => ExternalOperation::Succeeded,
        Some(1) => ExternalOperation::InFlight,
        _ => ExternalOperation::None,
    })
}

/// Status of external public or admin start, wake, restore, or rollback
/// operations targeting `sandbox_id` since `since`.
///
/// Checks `sandboxes.last_external_activated_at >= since` on `sandboxes_pkey`
/// (so expired `public_operations` receipts aren't required once stamped), plus
/// bounded `idx_public_operations_target_kind_state_settled` probes for
/// `queued`/`running` activations (`InFlight`) and mixed-version rollout
/// fallback when `sandboxes.last_external_activated_at IS NULL`. Distinguishes
/// a campaign-owned stopped sandbox (including one verified via
/// [`stopped_execution_ownership`]) from one with an external activation at or
/// after `since`. Takes no lock.
pub async fn external_activation_since(
    executor: impl Executor<'_>,
    sandbox_id: uuid::Uuid,
    since: time::OffsetDateTime,
) -> Result<ExternalOperation, DbError> {
    let target_id = PublicSandboxId::from(SandboxId::from_uuid(sandbox_id)).to_string();
    let code =
        sqlx::query_scalar::<_, i16>(sqlx::AssertSqlSafe(EXTERNAL_ACTIVATION_SINCE_SQL.as_str()))
            .bind(sandbox_id)
            .bind(target_id)
            .bind(since)
            .fetch_optional(executor.into_sqlx())
            .await?;
    Ok(match code {
        Some(2) => ExternalOperation::Succeeded,
        Some(1) => ExternalOperation::InFlight,
        _ => ExternalOperation::None,
    })
}

/// Freshness-gated live execution check for `sandbox_id` on the database clock
/// (`LIVE_CENSUS_MAX_AGE`, `LIVE_PLACEMENT_SETTLE` in production). Returns
/// [`LiveExecutionEvidence::Halted`] on missing/non-live rows, confirmed
/// terminal publishes at/after `GREATEST(lifecycle_changed_at, placement_changed_at)`,
/// retired K8s executions without a live replacement, or omission from a settled
/// fresh census; [`LiveExecutionEvidence::VerifiedLive`] only when both a fresh
/// confirmed publish (matching the active `'running'` K8s `(generation, pod_uid)`
/// at/after `created_at` when applicable) and a fresh reachable census agree.
/// Takes no lock.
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
                          OR (o.sandbox_id IS NOT NULL AND (s.active_node_id IS NULL OR o.node_id = s.active_node_id)
                              AND o.status = ANY($6) AND nfos.observed_payload -> $11 ->> 'status' = o.status
                              AND nfos.observed_at >= GREATEST(s.lifecycle_changed_at, s.placement_changed_at)
                              AND (s.managed_by <> $2 OR cur.id IS NULL OR (nfos.observed_at >= cur.created_at
                                   AND nfos.observed_payload -> $11 = jsonb_build_object('status', o.status, 'execution_generation', cur.generation, 'pod_uid', NULLIF(BTRIM(cur.pod_uid), '')))))
                          OR (s.managed_by = $2 AND ((cur.id IS NOT NULL AND (cur.terminated_at IS NOT NULL OR cur.state = ANY($7)))
                              OR (cur.id IS NULL AND EXISTS (SELECT 1 FROM sandbox_k8s_executions ret
                                  WHERE ret.sandbox_id = s.id AND NOT ret.active AND COALESCE(ret.terminated_at, ret.updated_at) >= s.lifecycle_changed_at))))
                          OR (s.placement = $9 AND s.active_node_id IS NOT NULL
                              AND GREATEST(s.placement_changed_at, COALESCE(cur.created_at, s.placement_changed_at)) < NOW() - make_interval(secs => $4::DOUBLE PRECISION)
                              AND nss_active.reachable IS TRUE AND nss_active.stale_after > NOW()
                              AND nss_active.sandbox_inventory_pruned_at > NOW() - make_interval(secs => $3::DOUBLE PRECISION)
                              AND nss_active.sandbox_inventory_pruned_at >= GREATEST(s.lifecycle_changed_at, s.placement_changed_at, COALESCE(cur.created_at, s.lifecycle_changed_at))
                              AND (o.sandbox_id IS NULL OR o.node_id <> s.active_node_id))
                        THEN 0::int2
                        WHEN o.sandbox_id IS NOT NULL AND (s.active_node_id IS NULL OR o.node_id = s.active_node_id)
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

/// Ownership of a campaign-stopped Kubernetes sandbox across pod replacement,
/// `node_drain` stopped-disk evacuation/re-placement, and implicit wakes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StoppedExecutionOwnership {
    /// Still `'stopped'` from `(expected_generation, expected_pod_uid)` (or its drain disk) with no live claim.
    Owned,
    /// Stop ownership intact while a force-drain stopped evacuation or unexpired `activation_attempt_id` is in flight.
    InFlight,
    /// Left `'stopped'`, moved to an unrelated stop disk, or mismatched `(expected_generation, expected_pod_uid)`.
    Superseded,
}

/// Ownership of `sandbox_id`'s `'stopped'` state relative to Kubernetes
/// execution `(expected_generation, expected_pod_uid)` stopped at `stopped_at`
/// (`settled_stopped_at` names the latest controller-settled `'stopped'`
/// `lifecycle_changed_at` for this stop episode).
///
/// Covers stops at `settled_stopped_at` and `node_drain` stopped evacuations/
/// re-placements backed by `expected_generation`'s ready `'disk'`/`'stop'`
/// snapshot (`timestamp <= expected_generation.terminated_at`). Dispatched,
/// unfinished wakes (`activation_attempt_target_state <> 'stopped'` or `NULL`)
/// resolve to [`StoppedExecutionOwnership::Superseded`] once expired; a
/// confirmed stopped materialization (`activation_attempt_target_state = 'stopped'`)
/// never started a guest and resolves to [`StoppedExecutionOwnership::Owned`]
/// once its lease expires. Takes no lock.
pub async fn stopped_execution_ownership(
    executor: impl Executor<'_>,
    sandbox_id: uuid::Uuid,
    stopped_at: time::OffsetDateTime,
    settled_stopped_at: time::OffsetDateTime,
    expected_generation: i64,
    expected_pod_uid: &PodUid,
) -> Result<StoppedExecutionOwnership, DbError> {
    let same_stop_retired_states = [SandboxLifecycle::Stopped.as_str(), "replaced", "forgotten"];
    let drain_retired_states = [SandboxLifecycle::Stopped.as_str(), "forgotten"];
    let code = sqlx::query_scalar::<_, i16>(sql!(
        "SELECT CASE
                    WHEN (s.evacuation_restore_target = $3 AND (s.active_node_id IS NULL
                            OR EXISTS (SELECT 1 FROM nodes n_fd WHERE n_fd.id = s.active_node_id AND n_fd.drain_phase = $14 AND n_fd.drain_mode = $15)))
                      OR (cur.id IS NOT NULL AND cur.activation_attempt_id IS NOT NULL AND COALESCE(cur.activation_attempt_expires_at > NOW(), TRUE))
                    THEN 1::int2 ELSE 2::int2 END
         FROM sandboxes s
         JOIN sandbox_k8s_executions halted ON halted.sandbox_id = s.id AND halted.generation = $6
         LEFT JOIN sandbox_k8s_executions cur ON cur.sandbox_id = s.id AND cur.active
         WHERE s.id = $1 AND s.managed_by = $2 AND s.lifecycle = $3 AND $13 >= $8 AND s.lifecycle_changed_at >= $13
           AND (cur.id IS NULL OR cur.generation >= halted.generation)
           AND NOT (cur.id IS NOT NULL AND cur.activation_attempt_id IS NOT NULL AND cur.activation_attempt_expires_at IS NOT NULL
               AND cur.activation_attempt_expires_at <= NOW()
               AND (cur.pod_materialized_at IS NOT NULL OR NULLIF(BTRIM(cur.pod_uid), '') IS NOT NULL OR cur.pod_ip IS NOT NULL OR cur.route_activation_id IS NOT NULL)
               AND NOT (cur.activation_attempt_target_state = $3 AND (
                   (cur.terminated_at IS NULL AND (cur.pod_materialized_at IS NOT NULL OR NULLIF(BTRIM(cur.pod_uid), '') IS NOT NULL)
                    AND s.evacuation_restore_target IS NULL AND (halted.active OR s.current_local_artifact_id IS NOT NULL))
                   OR (s.evacuation_restore_target = $3 AND (s.active_node_id IS NULL
                       OR EXISTS (SELECT 1 FROM nodes n_fd WHERE n_fd.id = s.active_node_id AND n_fd.drain_phase = $14 AND n_fd.drain_mode = $15))))))
           AND ((s.lifecycle_changed_at = $13 AND halted.active AND halted.terminated_at IS NULL
                 AND (NULLIF(BTRIM(halted.pod_uid), '') = $7
                      OR (NULLIF(BTRIM(halted.pod_uid), '') IS NULL AND halted.pod_materialized_at IS NOT NULL AND halted.updated_at >= $8)
                      OR (halted.activation_attempt_id IS NOT NULL AND COALESCE(halted.activation_attempt_expires_at > NOW(), TRUE)
                          AND halted.pod_materialized_at IS NOT NULL AND halted.updated_at >= $8))
                 AND (s.current_local_artifact_id IS NULL OR (s.current_local_artifact_kind = $4 AND s.current_local_artifact_origin = $5)))
                OR (NOT halted.active AND halted.terminated_at IS NOT NULL AND halted.terminated_at >= $8
                    AND NOT (halted.activation_attempt_id IS NOT NULL AND COALESCE(halted.activation_attempt_target_state <> $3, TRUE))
                    AND NOT EXISTS (SELECT 1 FROM sandbox_k8s_executions later
                        WHERE later.sandbox_id = s.id AND later.generation > halted.generation AND NOT later.active AND later.activation_attempt_id IS NOT NULL
                          AND COALESCE(later.activation_attempt_target_state <> $3, TRUE)
                          AND (later.pod_materialized_at IS NOT NULL OR NULLIF(BTRIM(later.pod_uid), '') IS NOT NULL OR later.pod_ip IS NOT NULL OR later.route_activation_id IS NOT NULL))
                    AND ((s.lifecycle_changed_at = $13 AND s.current_local_artifact_id IS NULL AND (cur.id IS NULL OR cur.activation_attempt_id IS NOT NULL)
                          AND NOT EXISTS (SELECT 1 FROM sandbox_k8s_executions later
                              WHERE later.sandbox_id = s.id AND later.generation > halted.generation AND NOT later.active
                                AND (later.pod_materialized_at IS NOT NULL OR NULLIF(BTRIM(later.pod_uid), '') IS NOT NULL OR later.pod_ip IS NOT NULL OR later.route_activation_id IS NOT NULL))
                          AND halted.state = ANY($11)
                          AND (NULLIF(BTRIM(halted.pod_uid), '') = $7 OR (NULLIF(BTRIM(halted.pod_uid), '') IS NULL AND halted.pod_materialized_at IS NOT NULL AND halted.updated_at >= $8)))
                         OR (s.current_local_artifact_id IS NOT NULL AND NULLIF(BTRIM(halted.pod_uid), '') = $7 AND halted.state = ANY($12)
                             AND s.current_local_artifact_kind = $4 AND s.current_local_artifact_origin = $5
                             AND EXISTS (SELECT 1 FROM snapshots sn
                                 WHERE sn.sandbox_id = s.id AND sn.local_artifact_id = s.current_local_artifact_id
                                   AND sn.type = $9 AND sn.state = $10 AND sn.artifact_kind = $4 AND sn.artifact_origin = $5 AND sn.timestamp <= halted.terminated_at)))))"
    ))
    .bind(sandbox_id)
    .bind(KUBERNETES_SUBSTRATE)
    .bind(SandboxLifecycle::Stopped.as_str())
    .bind(ArtifactKind::Disk.as_str())
    .bind(ArtifactOrigin::Stop.as_str())
    .bind(expected_generation)
    .bind(expected_pod_uid.as_str())
    .bind(stopped_at)
    .bind(SnapshotKind::Disk.as_str())
    .bind(SnapshotState::Ready.as_str())
    .bind(&same_stop_retired_states[..])
    .bind(&drain_retired_states[..])
    .bind(settled_stopped_at)
    .bind(NodeDrainPhase::Draining.as_str())
    .bind(NodeDrainMode::Forced.as_str())
    .fetch_optional(executor.into_sqlx())
    .await?;
    Ok(match code {
        Some(2) => StoppedExecutionOwnership::Owned,
        Some(1) => StoppedExecutionOwnership::InFlight,
        _ => StoppedExecutionOwnership::Superseded,
    })
}
