//! The Direct restore's candidate workers: the source node still holding a
//! suspended sandbox's local artifact, and the other workers that can
//! restore, from storage, the capture the shared rule selected
//! ([`crate::restore_source::select_restore_source`]). The source statement
//! checks the node against the local copy it will load, whatever that copy's
//! upload state: the pinned artifact's backup, else its newest ordered suspend
//! capture, else what the node published for its suspended record when no
//! suspend capture exists in that window, a retry reading its pre-claim window.
//!
//! A candidate must be a registered, reachable, schedulable Direct worker
//! (`node_direct`) whose artifact components can load the snapshot, and
//! whose runtime, guest and state format can load it too, a check each
//! statement skips when the caller says the environment gate refuses and
//! the snapshot names an environment. Each statement also reports what the
//! environment gate would refuse a candidate for, from
//! `pplx_space_node_status_store::environment_refusal`, and refuses it only
//! when the caller says the gate refuses.

use std::sync::LazyLock;

use pplx_space_accounts::NodeId;
use pplx_space_node_model::SubstrateKind;
use pplx_space_node_status_store::environment_refusal;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_portability::{
    capture_rank, capture_rank_in_retry_window, capture_registered_at, no_newer_suspend_capture,
    registered_before_restore_claim, restore_order_unordered,
    restore_order_unordered_in_retry_window, restore_pin_predates_claim,
    restore_retry_source_capture_is_current, sandbox_pins_stop_disk,
    snapshot_is_current_local_artifact,
};
use pplx_space_snapshot_model::{ArtifactOrigin, LocalArtifactId};
use pplx_space_sql_locator::sql;

use crate::restore_source::{
    RestoreSourceMode, RestoreSourcePlacement, RestoreSourceSelection, SelectedRestoreSource,
    select_restore_source,
};

#[cfg(test)]
mod tests;

/// A restore candidate worker, with what the environment gate would refuse
/// it for (an `EnvironmentRefusal` wire value); NULL when there's nothing to
/// refuse.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct RestoreCandidateRow {
    pub id: NodeId,
    pub node_api_endpoint: String,
    /// The snapshot's storage URI; NULL for the source node, which restores
    /// from its local artifact.
    pub storage_uri: Option<String>,
    pub source_node_id: Option<NodeId>,
    pub expected_local_artifact_id: Option<LocalArtifactId>,
    pub environment_refusal: Option<String>,
}

// Resolve compatibility metadata for the local copy `sos.node_id` will load:
// 0 = pinned `snapshots` row; 1 = newest ordered suspend capture in window;
// 2 = published `sandbox_observed_states` when no suspend capture row exists.
static SOURCE_SUSPENDED: LazyLock<String> = LazyLock::new(|| {
    let pinned = snapshot_is_current_local_artifact("s", "sn");
    let rank = capture_rank("sn");
    let unordered = restore_order_unordered("s");
    let (captured, no_newer) = (
        capture_registered_at("sn"),
        no_newer_suspend_capture("s", "sn"),
    );
    let refusal = environment_refusal("nss", "source_execution.execution_metadata->>'environment'");
    sql!(format!(
        "SELECT n.id, nd.node_api_endpoint, NULL::TEXT AS storage_uri, COALESCE(s.target_node_id, s.active_node_id) AS source_node_id, source_execution.expected_local_artifact_id, environment_gate.refusal AS environment_refusal \
         FROM sandboxes s JOIN sandbox_observed_states sos ON sos.sandbox_id = s.id AND sos.node_id = COALESCE(s.target_node_id, s.active_node_id) \
         CROSS JOIN LATERAL (SELECT CASE WHEN s.current_local_artifact_id IS NULL THEN {unordered} ELSE FALSE END AS unordered) win_guard \
         CROSS JOIN LATERAL (SELECT candidate.runtime, candidate.guest_os, candidate.guest_arch, candidate.state_format_name, candidate.state_format_version, candidate.execution_metadata, candidate.expected_local_artifact_id \
             FROM (SELECT 0 AS priority, sn.runtime, sn.guest_os, sn.guest_arch, sn.state_format_name, sn.state_format_version, sn.execution_metadata, COALESCE(s.current_local_artifact_id, sn.local_artifact_id) AS expected_local_artifact_id, NULL::BIGINT AS rank, cap.v AS captured_at, sn.local_artifact_id, \
                          (sn.runtime IS NOT NULL AND sn.guest_os IS NOT NULL AND sn.guest_arch IS NOT NULL AND sn.state_format_name IS NOT NULL AND sn.state_format_version IS NOT NULL) AS complete, sn.timestamp, sn.id \
                     FROM snapshots sn CROSS JOIN LATERAL (SELECT {captured} AS v) cap WHERE sn.sandbox_id = s.id AND sn.type = 'full' AND (sn.source_node_id IS NULL OR sn.source_node_id = COALESCE(s.target_node_id, s.active_node_id)) AND {pinned} \
                   UNION ALL \
                   SELECT 1 AS priority, sn.runtime, sn.guest_os, sn.guest_arch, sn.state_format_name, sn.state_format_version, sn.execution_metadata, sn.local_artifact_id AS expected_local_artifact_id, {rank} AS rank, cap.v AS captured_at, sn.local_artifact_id, \
                          (sn.runtime IS NOT NULL AND sn.guest_os IS NOT NULL AND sn.guest_arch IS NOT NULL AND sn.state_format_name IS NOT NULL AND sn.state_format_version IS NOT NULL) AS complete, sn.timestamp, sn.id \
                     FROM snapshots sn CROSS JOIN LATERAL (SELECT {captured} AS v) cap WHERE sn.sandbox_id = s.id AND sn.type = 'full' AND (sn.source_node_id IS NULL OR sn.source_node_id = COALESCE(s.target_node_id, s.active_node_id)) \
                      AND s.current_local_artifact_id IS NULL AND NOT win_guard.unordered AND (s.placement_changed_at IS NULL OR cap.v >= s.placement_changed_at) AND {no_newer} AND (sn.artifact_origin IS NULL OR sn.artifact_origin = $4) \
                   UNION ALL \
                   SELECT 2 AS priority, sos.runtime, sos.guest_os, sos.guest_arch, sos.state_format_name, sos.state_format_version, sos.execution_metadata, CASE WHEN s.current_local_artifact_kind = 'full' THEN s.current_local_artifact_id ELSE NULL::UUID END AS expected_local_artifact_id, NULL::BIGINT AS rank, NULL::TIMESTAMPTZ AS captured_at, NULL::UUID AS local_artifact_id, TRUE AS complete, NULL::TIMESTAMPTZ AS timestamp, NULL::UUID AS id \
                    WHERE sos.status = 'suspended' AND sos.runtime IS NOT NULL AND sos.guest_os IS NOT NULL AND sos.guest_arch IS NOT NULL AND sos.state_format_name IS NOT NULL AND sos.state_format_version IS NOT NULL \
                      AND (s.placement_changed_at IS NULL OR sos.observed_at >= s.placement_changed_at) \
                      AND (s.current_local_artifact_id IS NULL OR (s.current_local_artifact_kind = 'full' AND s.current_local_artifact_origin = $4)) \
                      AND (s.current_local_artifact_id IS NOT NULL OR NOT win_guard.unordered) \
                      AND NOT EXISTS (SELECT 1 FROM snapshots sn WHERE sn.sandbox_id = s.id AND sn.type = 'full' \
                            AND CASE WHEN s.current_local_artifact_id IS NOT NULL THEN {pinned} \
                                     ELSE (s.placement_changed_at IS NULL OR {captured} >= s.placement_changed_at) AND (sn.artifact_origin IS NULL OR sn.artifact_origin = $4) END) \
             ) candidate ORDER BY candidate.priority ASC, candidate.rank DESC NULLS LAST, candidate.captured_at DESC NULLS LAST, candidate.local_artifact_id DESC NULLS LAST, candidate.complete DESC, candidate.timestamp DESC NULLS LAST, candidate.id DESC NULLS LAST LIMIT 1) source_execution \
         JOIN nodes n ON n.id = sos.node_id JOIN node_direct nd ON nd.node_id = n.id JOIN node_status_snapshots nss ON nss.node_id = n.id CROSS JOIN LATERAL (SELECT {refusal} AS refusal) environment_gate \
         WHERE s.id = $1 AND s.current_local_artifact_kind IS DISTINCT FROM 'disk' AND n.managed_by = $2 AND n.role = 'worker' AND nd.deleted_at IS NULL AND COALESCE(n.state, 'registered') = 'registered' AND nss.reachable IS TRUE AND nss.stale_after > NOW() AND nss.scheduling_status = 'ready' \
           AND (source_execution.runtime = 'fc' OR (nss.execution_inventory_status = 'complete' AND nss.execution_inventory_received_at + (nss.stale_after - nss.observed_at) > NOW() AND source_execution.execution_metadata IS NOT NULL)) \
           AND source_execution.runtime IS NOT NULL AND source_execution.guest_os IS NOT NULL AND source_execution.guest_arch IS NOT NULL AND source_execution.state_format_name IS NOT NULL AND source_execution.state_format_version IS NOT NULL \
           AND (($3::BOOLEAN IS TRUE AND source_execution.execution_metadata->>'environment' IS NOT NULL) \
                OR EXISTS (SELECT 1 FROM node_runtime_installations runtime JOIN node_runtime_guests guest ON guest.node_id = runtime.node_id AND guest.runtime = runtime.runtime AND guest.runtime_version = runtime.runtime_version \
                  WHERE runtime.node_id = n.id AND runtime.runtime = source_execution.runtime AND guest.guest_os = source_execution.guest_os AND guest.guest_arch = source_execution.guest_arch \
                    AND EXISTS (SELECT 1 FROM node_runtime_state_formats sf WHERE sf.node_id = runtime.node_id AND sf.runtime = runtime.runtime AND sf.runtime_version = runtime.runtime_version AND sf.state_format_name = source_execution.state_format_name AND split_part(sf.state_format_version, '.', 1) = split_part(source_execution.state_format_version, '.', 1) AND sf.can_load IS TRUE))) \
           AND NOT EXISTS (SELECT 1 FROM jsonb_to_recordset(COALESCE(source_execution.execution_metadata->'components', '[]'::jsonb)) AS req(kind text, role text, digest text, version text, format text) \
                WHERE (source_execution.runtime <> 'fc' OR req.kind IS DISTINCT FROM 'kernel') AND NOT EXISTS (SELECT 1 FROM node_artifact_components inst WHERE inst.node_id = n.id AND inst.kind = req.kind AND inst.role_key = COALESCE(req.role, '') \
                  AND ((req.digest IS NOT NULL AND inst.digest = req.digest) OR (req.digest IS NULL AND (req.version IS NULL OR inst.version = req.version) AND (req.format IS NULL OR inst.format = req.format))))) \
           AND ($3::BOOLEAN IS FALSE OR environment_gate.refusal IS NULL) LIMIT 1"
    ))
});

static SOURCE_RETRY: LazyLock<String> = LazyLock::new(|| {
    let pinned = snapshot_is_current_local_artifact("s", "sn");
    let pin_pre_claim = restore_pin_predates_claim("s");
    let window = registered_before_restore_claim("s", "sn");
    let retry_current = restore_retry_source_capture_is_current("s", "sn");
    let retry_rank = capture_rank_in_retry_window("s", "sn");
    let unordered_retry = restore_order_unordered_in_retry_window("s");
    let captured = capture_registered_at("sn");
    let refusal = environment_refusal("nss", "source_execution.execution_metadata->>'environment'");
    sql!(format!(
        "SELECT n.id, nd.node_api_endpoint, NULL::TEXT AS storage_uri, COALESCE(s.target_node_id, s.active_node_id) AS source_node_id, source_execution.expected_local_artifact_id, environment_gate.refusal AS environment_refusal \
         FROM sandboxes s JOIN sandbox_observed_states sos ON sos.sandbox_id = s.id AND sos.node_id = COALESCE(s.target_node_id, s.active_node_id) \
         CROSS JOIN LATERAL (SELECT {pin_pre_claim} AS pin_pre_claim, {unordered_retry} AS unordered) win_guard \
         CROSS JOIN LATERAL (SELECT candidate.runtime, candidate.guest_os, candidate.guest_arch, candidate.state_format_name, candidate.state_format_version, candidate.execution_metadata, candidate.expected_local_artifact_id \
             FROM (SELECT 0 AS priority, sn.runtime, sn.guest_os, sn.guest_arch, sn.state_format_name, sn.state_format_version, sn.execution_metadata, sn.local_artifact_id AS expected_local_artifact_id, NULL::BIGINT AS rank, cap.v AS captured_at, sn.local_artifact_id, \
                          (sn.runtime IS NOT NULL AND sn.guest_os IS NOT NULL AND sn.guest_arch IS NOT NULL AND sn.state_format_name IS NOT NULL AND sn.state_format_version IS NOT NULL) AS complete, sn.timestamp, sn.id \
                     FROM snapshots sn CROSS JOIN LATERAL (SELECT {captured} AS v) cap WHERE sn.sandbox_id = s.id AND sn.type = 'full' AND (sn.source_node_id IS NULL OR sn.source_node_id = COALESCE(s.target_node_id, s.active_node_id)) AND {pinned} AND {window} \
                   UNION ALL \
                   SELECT 1 AS priority, sn.runtime, sn.guest_os, sn.guest_arch, sn.state_format_name, sn.state_format_version, sn.execution_metadata, sn.local_artifact_id AS expected_local_artifact_id, {retry_rank} AS rank, cap.v AS captured_at, sn.local_artifact_id, \
                          (sn.runtime IS NOT NULL AND sn.guest_os IS NOT NULL AND sn.guest_arch IS NOT NULL AND sn.state_format_name IS NOT NULL AND sn.state_format_version IS NOT NULL) AS complete, sn.timestamp, sn.id \
                     FROM snapshots sn CROSS JOIN LATERAL (SELECT {captured} AS v) cap WHERE sn.sandbox_id = s.id AND sn.type = 'full' AND (sn.source_node_id IS NULL OR sn.source_node_id = COALESCE(s.target_node_id, s.active_node_id)) \
                      AND NOT win_guard.pin_pre_claim AND NOT win_guard.unordered AND {retry_current} \
                   UNION ALL \
                   SELECT 2 AS priority, sos.runtime, sos.guest_os, sos.guest_arch, sos.state_format_name, sos.state_format_version, sos.execution_metadata, CASE WHEN s.current_local_artifact_kind = 'full' THEN s.current_local_artifact_id ELSE NULL::UUID END AS expected_local_artifact_id, NULL::BIGINT AS rank, NULL::TIMESTAMPTZ AS captured_at, NULL::UUID AS local_artifact_id, TRUE AS complete, NULL::TIMESTAMPTZ AS timestamp, NULL::UUID AS id \
                    WHERE sos.status = 'suspended' AND sos.runtime IS NOT NULL AND sos.guest_os IS NOT NULL AND sos.guest_arch IS NOT NULL AND sos.state_format_name IS NOT NULL AND sos.state_format_version IS NOT NULL \
                      AND (s.placement_changed_at IS NULL OR sos.observed_at >= s.placement_changed_at) \
                      AND (s.lifecycle_changed_at IS NULL OR sos.observed_at < s.lifecycle_changed_at) \
                      AND (s.current_local_artifact_id IS NULL OR (s.current_local_artifact_kind = 'full' AND s.current_local_artifact_origin = $4)) \
                      AND NOT win_guard.pin_pre_claim AND NOT win_guard.unordered \
                      AND NOT EXISTS (SELECT 1 FROM snapshots sn WHERE sn.sandbox_id = s.id AND sn.type = 'full' \
                            AND (NOT ({window}) OR ((s.placement_changed_at IS NULL OR s.lifecycle_changed_at IS NULL OR s.placement_changed_at >= s.lifecycle_changed_at OR {captured} >= s.placement_changed_at) AND (sn.artifact_origin IS NULL OR sn.artifact_origin = $4)))) \
             ) candidate ORDER BY candidate.priority ASC, candidate.rank DESC NULLS LAST, candidate.captured_at DESC NULLS LAST, candidate.local_artifact_id DESC NULLS LAST, candidate.complete DESC, candidate.timestamp DESC NULLS LAST, candidate.id DESC NULLS LAST LIMIT 1) source_execution \
         JOIN nodes n ON n.id = sos.node_id JOIN node_direct nd ON nd.node_id = n.id JOIN node_status_snapshots nss ON nss.node_id = n.id CROSS JOIN LATERAL (SELECT {refusal} AS refusal) environment_gate \
         WHERE s.id = $1 AND s.current_local_artifact_kind IS DISTINCT FROM 'disk' AND n.managed_by = $2 AND n.role = 'worker' AND nd.deleted_at IS NULL AND COALESCE(n.state, 'registered') = 'registered' AND nss.reachable IS TRUE AND nss.stale_after > NOW() AND nss.scheduling_status = 'ready' \
           AND (source_execution.runtime = 'fc' OR (nss.execution_inventory_status = 'complete' AND nss.execution_inventory_received_at + (nss.stale_after - nss.observed_at) > NOW() AND source_execution.execution_metadata IS NOT NULL)) \
           AND source_execution.runtime IS NOT NULL AND source_execution.guest_os IS NOT NULL AND source_execution.guest_arch IS NOT NULL AND source_execution.state_format_name IS NOT NULL AND source_execution.state_format_version IS NOT NULL \
           AND (($3::BOOLEAN IS TRUE AND source_execution.execution_metadata->>'environment' IS NOT NULL) \
                OR EXISTS (SELECT 1 FROM node_runtime_installations runtime JOIN node_runtime_guests guest ON guest.node_id = runtime.node_id AND guest.runtime = runtime.runtime AND guest.runtime_version = runtime.runtime_version \
                  WHERE runtime.node_id = n.id AND runtime.runtime = source_execution.runtime AND guest.guest_os = source_execution.guest_os AND guest.guest_arch = source_execution.guest_arch \
                    AND EXISTS (SELECT 1 FROM node_runtime_state_formats sf WHERE sf.node_id = runtime.node_id AND sf.runtime = runtime.runtime AND sf.runtime_version = runtime.runtime_version AND sf.state_format_name = source_execution.state_format_name AND split_part(sf.state_format_version, '.', 1) = split_part(source_execution.state_format_version, '.', 1) AND sf.can_load IS TRUE))) \
           AND NOT EXISTS (SELECT 1 FROM jsonb_to_recordset(COALESCE(source_execution.execution_metadata->'components', '[]'::jsonb)) AS req(kind text, role text, digest text, version text, format text) \
                WHERE (source_execution.runtime <> 'fc' OR req.kind IS DISTINCT FROM 'kernel') AND NOT EXISTS (SELECT 1 FROM node_artifact_components inst WHERE inst.node_id = n.id AND inst.kind = req.kind AND inst.role_key = COALESCE(req.role, '') \
                  AND ((req.digest IS NOT NULL AND inst.digest = req.digest) OR (req.digest IS NULL AND (req.version IS NULL OR inst.version = req.version) AND (req.format IS NULL OR inst.format = req.format))))) \
           AND ($3::BOOLEAN IS FALSE OR environment_gate.refusal IS NULL) LIMIT 1"
    ))
});

/// Remote statement (`$1` = sandbox id, `$2` = limit, `$3` = Direct substrate,
/// `$4` = environment gate refuses, `$5` = storage URI, `$6` = snapshot id).
static REMOTE: LazyLock<String> = LazyLock::new(|| {
    let pins_stop_disk = sandbox_pins_stop_disk("s");
    let refusal = environment_refusal(
        "nss",
        "selected_snapshot.execution_metadata->>'environment'",
    );
    sql!(format!(
        "WITH selected_snapshot AS (SELECT ssl.storage_connection_string AS storage_uri, CASE WHEN s.current_local_artifact_kind = 'disk' THEN NULL ELSE COALESCE(sn.source_node_id, s.target_node_id, s.active_node_id) END AS source_node_id, sn.local_artifact_id AS expected_local_artifact_id, sn.runtime, sn.guest_os, sn.guest_arch, sn.state_format_name, sn.state_format_version, sn.execution_metadata FROM sandboxes s JOIN snapshots sn ON sn.sandbox_id = s.id JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = sn.id WHERE s.id = $1 AND NOT {pins_stop_disk} AND sn.id = $6 AND sn.state = 'ready' AND ssl.orphaned_at IS NULL AND ssl.storage_connection_string = $5 LIMIT 1) \
         SELECT n.id, nd.node_api_endpoint, selected_snapshot.storage_uri, selected_snapshot.source_node_id, selected_snapshot.expected_local_artifact_id, environment_gate.refusal AS environment_refusal \
         FROM selected_snapshot JOIN nodes n ON n.id IS DISTINCT FROM selected_snapshot.source_node_id JOIN node_direct nd ON nd.node_id = n.id JOIN node_status_snapshots nss ON nss.node_id = n.id CROSS JOIN LATERAL (SELECT {refusal} AS refusal) environment_gate \
         WHERE n.managed_by = $3 AND n.role = 'worker' AND nd.deleted_at IS NULL AND COALESCE(n.state, 'registered') = 'registered' AND nss.reachable IS TRUE AND nss.stale_after > NOW() AND nss.scheduling_status = 'ready' \
           AND (selected_snapshot.runtime = 'fc' OR (nss.execution_inventory_status = 'complete' AND nss.execution_inventory_received_at + (nss.stale_after - nss.observed_at) > NOW() AND selected_snapshot.execution_metadata IS NOT NULL)) \
           AND selected_snapshot.runtime IS NOT NULL AND selected_snapshot.guest_os IS NOT NULL AND selected_snapshot.guest_arch IS NOT NULL AND selected_snapshot.state_format_name IS NOT NULL AND selected_snapshot.state_format_version IS NOT NULL \
           AND (($4::BOOLEAN IS TRUE AND selected_snapshot.execution_metadata->>'environment' IS NOT NULL) \
                OR EXISTS (SELECT 1 FROM node_runtime_installations runtime JOIN node_runtime_guests guest ON guest.node_id = runtime.node_id AND guest.runtime = runtime.runtime AND guest.runtime_version = runtime.runtime_version \
                  WHERE runtime.node_id = n.id AND runtime.runtime = selected_snapshot.runtime AND guest.guest_os = selected_snapshot.guest_os AND guest.guest_arch = selected_snapshot.guest_arch \
                    AND EXISTS (SELECT 1 FROM node_runtime_state_formats sf WHERE sf.node_id = runtime.node_id AND sf.runtime = runtime.runtime AND sf.runtime_version = runtime.runtime_version AND sf.state_format_name = selected_snapshot.state_format_name AND split_part(sf.state_format_version, '.', 1) = split_part(selected_snapshot.state_format_version, '.', 1) AND sf.can_load IS TRUE))) \
           AND NOT EXISTS (SELECT 1 FROM jsonb_to_recordset(COALESCE(selected_snapshot.execution_metadata->'components', '[]'::jsonb)) AS req(kind text, role text, digest text, version text, format text) \
                WHERE (selected_snapshot.runtime <> 'fc' OR req.kind IS DISTINCT FROM 'kernel') AND NOT EXISTS (SELECT 1 FROM node_artifact_components inst WHERE inst.node_id = n.id AND inst.kind = req.kind AND inst.role_key = COALESCE(req.role, '') \
                  AND ((req.digest IS NOT NULL AND inst.digest = req.digest) OR (req.digest IS NULL AND (req.version IS NULL OR inst.version = req.version) AND (req.format IS NULL OR inst.format = req.format))))) \
           AND ($4::BOOLEAN IS FALSE OR environment_gate.refusal IS NULL) ORDER BY random() LIMIT $2"
    ))
});

/// The source node that can restore the sandbox from its local artifact,
/// if any: the row's `target_node_id`, else its `active_node_id`, with an
/// observed state there. `restore_retry` reads the retry's pre-claim window;
/// `environment_refuses` drops a candidate the environment gate refuses, and,
/// for a copy that names an environment, replaces the runtime check.
pub async fn source_candidates(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    restore_retry: bool,
    environment_refuses: bool,
) -> Result<Vec<RestoreCandidateRow>, DbError> {
    let query = if restore_retry {
        SOURCE_RETRY.as_str()
    } else {
        SOURCE_SUSPENDED.as_str()
    };
    Ok(
        sqlx::query_as::<_, RestoreCandidateRow>(sqlx::AssertSqlSafe(query))
            .bind(sandbox_id.as_uuid())
            .bind(SubstrateKind::Space)
            .bind(environment_refuses)
            .bind(ArtifactOrigin::Suspend.as_str())
            .fetch_all(executor.into_sqlx())
            .await?,
    )
}

/// Up to `limit` workers other than the capture's source node that can
/// restore `selected`, the capture the shared rule selected for the sandbox,
/// from storage, in random order. `environment_refuses` drops a candidate the
/// environment gate refuses, and, for a capture that names an environment,
/// replaces the runtime check.
pub async fn remote_candidates_for_selected(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    selected: &SelectedRestoreSource,
    limit: i64,
    environment_refuses: bool,
) -> Result<Vec<RestoreCandidateRow>, DbError> {
    Ok(
        sqlx::query_as::<_, RestoreCandidateRow>(sqlx::AssertSqlSafe(REMOTE.as_str()))
            .bind(sandbox_id.as_uuid())
            .bind(limit)
            .bind(SubstrateKind::Space)
            .bind(environment_refuses)
            .bind(&selected.storage_connection_string)
            .bind(selected.snapshot_id)
            .fetch_all(executor.into_sqlx())
            .await?,
    )
}

/// Resolve the capture via [`select_restore_source`] and return up to `limit`
/// workers other than its source node ([`remote_candidates_for_selected`]), or
/// an empty list when no capture is selectable.
pub async fn remote_candidates(
    executor: impl Executor<'_> + Copy,
    sandbox_id: SandboxId,
    restore_retry: bool,
    limit: i64,
    environment_refuses: bool,
) -> Result<Vec<RestoreCandidateRow>, DbError> {
    let mode = RestoreSourceMode::or_retry(RestoreSourceMode::NewestFull, restore_retry);
    let RestoreSourceSelection::Selected(selected) =
        select_restore_source(executor, sandbox_id, mode, RestoreSourcePlacement::Any).await?
    else {
        return Ok(Vec::new());
    };
    remote_candidates_for_selected(executor, sandbox_id, &selected, limit, environment_refuses)
        .await
}

/// Whether the worker holding the sandbox's local copy, its
/// `target_node_id`, else its `active_node_id`, is still registered: its
/// `node_direct` row isn't deleted and its `nodes` row isn't a `deleted`
/// tombstone. A registered worker may take the restore once it's eligible
/// again.
pub async fn source_node_registered(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<bool, DbError> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT EXISTS (
             SELECT 1
               FROM sandboxes s
               JOIN nodes n ON n.id = COALESCE(s.target_node_id, s.active_node_id)
               JOIN node_direct nd ON nd.node_id = n.id AND nd.deleted_at IS NULL
              WHERE s.id = $1
                AND n.managed_by = $2
                AND n.role = 'worker'
                AND COALESCE(n.state, 'registered') != 'deleted'
         )"
    ))
    .bind(sandbox_id.as_uuid())
    .bind(SubstrateKind::Space)
    .fetch_one(executor.into_sqlx())
    .await?)
}
