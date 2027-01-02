//! Target-readiness and target-settlement probes over `pending` sandbox items.

use std::sync::LazyLock;

use pplx_space_accounts::NodeId;
use pplx_space_node_model::SubstrateKind;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::SandboxLifecycle;
use pplx_space_sandbox_teardown::observed_states::publish_carries_execution;
use pplx_space_snapshot_model::{ArtifactKind, ArtifactOrigin, SnapshotKind, SnapshotState};
use pplx_space_sql_locator::sql;
use sqlx::types::Json;

use super::{
    CandidateRow, SubjectRow, SubjectSandbox, TARGET_START_FAILED_CLEANUP_PREFIX,
    TARGET_START_FAILED_RECOVERY_CLEANUP_PREFIX, TARGET_START_SETTLED, TARGET_START_SETTLED_PREFIX,
    TARGET_STARTING, TARGET_STARTING_PREFIX, decode_subject_row, min_uuid_after,
};
use crate::items::receipts::{STARTED_HOLD_PREFIX, UNSTARTED_PREFIX};
use crate::{CampaignId, CampaignKind, CampaignPhase, ItemPhase, SubjectKind};

/// One bounded probe window returned by [`started_pending_target_sandboxes`].
#[derive(Clone, Debug, PartialEq)]
pub struct StartedPendingTargetPage {
    /// Whether leasing, cluster-slot, canary, and failure-budget gates allowed probing.
    pub gate_open: bool,
    /// Pending rows examined in this `limit` window (`0..=limit`), matched or not.
    pub probed: usize,
    /// Greatest `subject_id` in this `limit` window (`None` when `probed == 0` or `!gate_open`).
    pub last_probed: Option<uuid::Uuid>,
    /// Matching target-ready or target-settled items in the window, ordered by `sandbox_id`.
    pub items: Vec<StartedPendingTargetSandbox>,
}

/// One matching item in [`StartedPendingTargetPage::items`], ordered by `sandbox_id`.
#[derive(Clone, Debug, PartialEq)]
pub struct StartedPendingTargetSandbox {
    pub sandbox_id: uuid::Uuid,
    pub node_id: Option<NodeId>,
    pub remaining_node_slots: Option<u64>,
    pub remaining_cluster_slots: u64,
    pub started_on_target: bool,
    pub starting_on_target: bool,
    /// Present while the `sandboxes` row exists (`None` once deleted after settling).
    pub sandbox: Option<SubjectSandbox>,
}

#[derive(sqlx::FromRow)]
struct StartedPendingTargetRow {
    gate_open: bool,
    probed_count: i64,
    last_probed: Option<uuid::Uuid>,
    matched_sandbox_id: Option<uuid::Uuid>,
    started_on_target: Option<bool>,
    starting_on_target: Option<bool>,
    sandbox_present: Option<bool>,
    node_id: Option<NodeId>,
    remaining_node_slots: Option<i64>,
    remaining_cluster_slots: Option<i64>,
    lifecycle: Option<String>,
    lifecycle_changed_at: Option<time::OffsetDateTime>,
    pinned_stop_disk: Option<bool>,
    published: Option<bool>,
    disk_has_execution: Option<bool>,
    execution_metadata: Option<Json<serde_json::Value>>,
    runtime: Option<String>,
    runtime_version: Option<String>,
    state_format_name: Option<String>,
    state_format_version: Option<String>,
    disk_execution_metadata: Option<Json<serde_json::Value>>,
    disk_runtime: Option<String>,
    disk_runtime_version: Option<String>,
    disk_state_format_name: Option<String>,
    disk_state_format_version: Option<String>,
}

// `pending_window` is `MATERIALIZED` ahead of `matched_candidates` so Postgres
// caps the `(campaign_id, phase, subject_id)` index walk to `$19` rows before
// running per-item joins and lateral snapshot probes, while `window_summary`
// still returns `(gate_open, probed_count, last_probed)` when zero rows match.
pub(crate) static STARTED_PENDING_TARGET: LazyLock<String> = LazyLock::new(|| {
    let published = publish_carries_execution("o");
    let published_row = publish_carries_execution("o_row");
    let disk_published = publish_carries_execution("disk");
    let node_evidence = pplx_space_node_status_store::environment_evidence("nss");
    let fr_kind = CampaignKind::SandboxForceRestarts.as_str();
    sql!(format!(
        "WITH in_flight AS (
             SELECT o_if.node_id, count(*) AS items
             FROM runtime_upgrade_items i_if
             JOIN runtime_upgrade_campaigns c_if ON c_if.id = i_if.campaign_id
             LEFT JOIN LATERAL (SELECT CASE WHEN starts_with(i_if.last_error, $31) THEN substr(i_if.last_error, char_length($31) + 1) ELSE i_if.last_error END AS err_body) if_eb ON TRUE
             LEFT JOIN LATERAL (
                 SELECT o_row.node_id FROM sandbox_observed_states o_row
                 WHERE NOT (
                         c_if.kind = '{fr_kind}'
                         AND (
                             COALESCE(if_eb.err_body = $20 OR starts_with(if_eb.err_body, $21) OR starts_with(if_eb.err_body, $26) OR starts_with(if_eb.err_body, $27), FALSE)
                             OR (COALESCE(if_eb.err_body = $22 OR starts_with(if_eb.err_body, $23), FALSE)
                                 AND NOT EXISTS (SELECT 1 FROM sandboxes s_if WHERE s_if.id = i_if.subject_id
                                     AND NOT (s_if.lifecycle = ANY($28) OR (s_if.lifecycle = ANY($25) AND {published_row} AND o_row.execution_metadata ->> 'environment' IS NOT DISTINCT FROM c_if.to_environment_ref))))
                         )
                     ) AND o_row.sandbox_id = i_if.subject_id LIMIT 1
             ) o_if ON TRUE
             WHERE i_if.campaign_id = $1 AND i_if.phase = $12 GROUP BY o_if.node_id
         ),
         in_flight_cluster AS (SELECT COALESCE(sum(items), 0)::bigint AS total FROM in_flight),
         campaign_gate AS (
             SELECT c.id, c.kind, c.phase, c.to_environment_ref, c.max_in_flight_per_node, c.max_in_flight_per_cluster, ifc.total AS cluster_in_flight,
                    (c.phase = $16 AND EXISTS (SELECT 1 FROM (SELECT sp.subject_id FROM runtime_upgrade_items sp WHERE sp.campaign_id = $1 AND sp.phase = $9 AND sp.started = TRUE AND CASE WHEN sp.last_error IS NULL OR starts_with(sp.last_error, $11) THEN FALSE WHEN sp.attempts > 0 OR sp.last_error = 'run started' OR starts_with(sp.last_error, $31) OR sp.last_error = $20 OR starts_with(sp.last_error, $21) OR sp.last_error = $22 OR starts_with(sp.last_error, $23) OR starts_with(sp.last_error, $26) OR starts_with(sp.last_error, $27) THEN TRUE ELSE FALSE END ORDER BY sp.subject_id LIMIT 1) sp_probe)) AS canary_pinned
             FROM runtime_upgrade_campaigns c CROSS JOIN in_flight_cluster ifc
             WHERE c.id = $1 AND c.phase = ANY($15)
               AND ifc.total < (CASE WHEN c.phase = $16 THEN 1 ELSE c.max_in_flight_per_cluster END)
               AND (c.phase <> $16 OR NOT EXISTS (SELECT 1 FROM (SELECT done_i.subject_id FROM runtime_upgrade_items done_i WHERE done_i.campaign_id = $1 AND done_i.phase = $17 ORDER BY done_i.subject_id LIMIT 1) done_probe))
               AND (SELECT count(*) FROM (SELECT failed_i.subject_id FROM runtime_upgrade_items failed_i WHERE failed_i.campaign_id = $1 AND failed_i.phase = $18 ORDER BY failed_i.subject_id LIMIT GREATEST(c.failure_budget, 0)) capped_failed) < c.failure_budget
         ),
         pending_window AS MATERIALIZED (
             SELECT i.subject_id, i.last_error, i.attempts, i.started FROM runtime_upgrade_items i
             WHERE EXISTS (SELECT 1 FROM campaign_gate) AND $30 AND i.campaign_id = $1 AND i.phase = $9 AND i.subject_id >= $29
             ORDER BY i.subject_id LIMIT $19
         ),
         window_summary AS (
             SELECT EXISTS (SELECT 1 FROM campaign_gate) AS gate_open, count(*)::bigint AS probed_count,
                    (SELECT pw_last.subject_id FROM pending_window pw_last ORDER BY pw_last.subject_id DESC LIMIT 1) AS last_probed
             FROM pending_window pw
         ),
         matched_candidates AS (
             SELECT pw.subject_id AS matched_sandbox_id,
                    (rec.settled_rec AND (s.id IS NULL OR s.managed_by = $2)) AS started_on_target,
                    ((rec.cleanup_rec OR rec.starting_rec) AND (s.id IS NULL OR s.managed_by = $2)) AS starting_on_target,
                    (s.id IS NOT NULL) AS sandbox_present,
                    CASE WHEN ts.nodeless THEN NULL::uuid ELSE o.node_id END AS node_id,
                    CASE WHEN NOT ts.nodeless AND o.node_id IS NOT NULL THEN GREATEST(cg.max_in_flight_per_node - COALESCE(ifn.items, 0), 0) END AS remaining_node_slots,
                    GREATEST((CASE WHEN cg.phase = $16 THEN 1 ELSE cg.max_in_flight_per_cluster END) - cg.cluster_in_flight, 0) AS remaining_cluster_slots,
                    s.lifecycle, s.lifecycle_changed_at, (disk.id IS NOT NULL) AS pinned_stop_disk,
                    (s.id IS NOT NULL AND {published}) AS published, (disk.id IS NOT NULL AND {disk_published}) AS disk_has_execution,
                    o.execution_metadata, o.runtime, o.runtime_version, o.state_format_name, o.state_format_version,
                    disk.execution_metadata AS disk_execution_metadata, disk.runtime AS disk_runtime, disk.runtime_version AS disk_runtime_version,
                    disk.state_format_name AS disk_state_format_name, disk.state_format_version AS disk_state_format_version
             FROM pending_window pw CROSS JOIN campaign_gate cg
             LEFT JOIN sandboxes s ON s.id = pw.subject_id
             LEFT JOIN sandbox_observed_states o ON o.sandbox_id = pw.subject_id
             LEFT JOIN node_status_snapshots nss ON nss.node_id = o.node_id
             LEFT JOIN in_flight ifn ON ifn.node_id = o.node_id
             LEFT JOIN LATERAL (
                 SELECT sn.id, sn.execution_metadata, sn.runtime, sn.runtime_version, sn.state_format_name, sn.state_format_version
                 FROM snapshots sn
                 WHERE s.lifecycle = $4 AND s.current_local_artifact_id IS NOT NULL
                   AND s.current_local_artifact_kind = $5 AND s.current_local_artifact_origin = $6
                   AND sn.sandbox_id = s.id AND sn.local_artifact_id = s.current_local_artifact_id
                   AND sn.type = $7 AND sn.state = $10 AND sn.artifact_kind = $5 AND sn.artifact_origin = $6
                 ORDER BY sn.timestamp DESC, sn.id DESC LIMIT 1
             ) disk ON TRUE
             CROSS JOIN LATERAL (SELECT CASE WHEN starts_with(pw.last_error, $31) THEN substr(pw.last_error, char_length($31) + 1) ELSE pw.last_error END AS err_body) eb
             CROSS JOIN LATERAL (
                 SELECT ($24 AND COALESCE(eb.err_body = $20 OR starts_with(eb.err_body, $21), FALSE)) AS settled_rec,
                        ($24 AND COALESCE(starts_with(eb.err_body, $26) OR starts_with(eb.err_body, $27), FALSE)) AS cleanup_rec,
                        ($24 AND COALESCE(eb.err_body = $22 OR starts_with(eb.err_body, $23), FALSE)) AS starting_rec
             ) rec
             CROSS JOIN LATERAL (
                 SELECT (cg.kind = '{fr_kind}' AND (
                     ((rec.settled_rec OR rec.cleanup_rec) AND (s.id IS NULL OR s.managed_by = $2))
                     OR (rec.starting_rec AND (s.id IS NULL OR (s.managed_by = $2 AND (s.lifecycle = ANY($28)
                         OR (s.lifecycle = ANY($25) AND {published} AND o.execution_metadata ->> 'environment' IS NOT DISTINCT FROM cg.to_environment_ref)))))
                 )) AS nodeless
             ) ts
             WHERE (NOT cg.canary_pinned OR (pw.started = TRUE AND CASE WHEN pw.last_error IS NULL OR starts_with(pw.last_error, $11) THEN FALSE WHEN pw.attempts > 0 OR pw.last_error = 'run started' OR starts_with(pw.last_error, $31) OR pw.last_error = $20 OR starts_with(pw.last_error, $21) OR pw.last_error = $22 OR starts_with(pw.last_error, $23) OR starts_with(pw.last_error, $26) OR starts_with(pw.last_error, $27) THEN TRUE ELSE FALSE END))
               AND (NOT $24 OR (pw.last_error IS NOT NULL AND NOT starts_with(pw.last_error, $11)))
               AND (ts.nodeless OR o.node_id IS NULL OR (nss.reachable IS TRUE AND {node_evidence} AND COALESCE(ifn.items, 0) < cg.max_in_flight_per_node AND NOT (o.node_id = ANY($14))))
               AND (((rec.settled_rec OR rec.cleanup_rec OR rec.starting_rec) AND (s.id IS NULL OR s.managed_by = $2))
                   OR (s.id IS NOT NULL AND s.managed_by = $2 AND s.lifecycle = ANY($3) AND (
                       (disk.id IS NOT NULL AND {disk_published} AND (jsonb_typeof(disk.execution_metadata -> 'environment') IS DISTINCT FROM 'string' OR disk.execution_metadata ->> 'environment' = cg.to_environment_ref))
                       OR (NOT (disk.id IS NOT NULL AND {disk_published}) AND {published} AND (jsonb_typeof(o.execution_metadata -> 'environment') IS DISTINCT FROM 'string' OR o.execution_metadata ->> 'environment' = cg.to_environment_ref))
                   )))
               AND NOT EXISTS (
                   SELECT 1 FROM runtime_upgrade_campaigns other_c JOIN runtime_upgrade_items other_i ON other_i.campaign_id = other_c.id AND other_i.subject_kind = $8 AND other_i.subject_id = pw.subject_id
                   WHERE other_c.id <> cg.id AND other_c.phase <> $13 AND other_i.phase = $12 AND other_i.lease_expires_at > clock_timestamp()
               )
         )
         SELECT ws.gate_open, ws.probed_count, ws.last_probed, mc.matched_sandbox_id, mc.started_on_target, mc.starting_on_target,
                mc.sandbox_present, mc.node_id, mc.remaining_node_slots, mc.remaining_cluster_slots, mc.lifecycle, mc.lifecycle_changed_at,
                mc.pinned_stop_disk, mc.published, mc.disk_has_execution, mc.execution_metadata, mc.runtime, mc.runtime_version,
                mc.state_format_name, mc.state_format_version, mc.disk_execution_metadata, mc.disk_runtime, mc.disk_runtime_version,
                mc.disk_state_format_name, mc.disk_state_format_version
         FROM window_summary ws LEFT JOIN matched_candidates mc ON TRUE ORDER BY mc.matched_sandbox_id",
    ))
});

/// Probe up to `limit` pending `sandbox` items of an active (`canary` or
/// `rolling`) `campaign_id` after `after` (in `subject_id` keyset order),
/// returning the window's probe count and tail cursor plus matching items.
/// Retained receipts on `failed` items or `aborted` campaigns preserve
/// target-side evidence for operator/reconciler cleanup without re-leasing.
/// Takes no lock.
pub async fn started_pending_target_sandboxes(
    exec: impl Executor<'_>,
    cid: CampaignId,
    by: SubstrateKind,
    excl: &[NodeId],
    after: Option<uuid::Uuid>,
    limit: u32,
) -> Result<StartedPendingTargetPage, DbError> {
    let lcs = [
        SandboxLifecycle::Stopped.as_str(),
        SandboxLifecycle::Started.as_str(),
        SandboxLifecycle::Paused.as_str(),
    ];
    let mode = PendingTargetMode {
        lifecycles: &lcs,
        require_started_run: true,
    };
    pending_target_sandboxes(exec, cid, by, mode, excl, after, limit).await
}

/// Probe up to `limit` pending `'stopped'` `sandbox` items of `campaign_id`
/// after `after` that already have a target-side published (or unbound)
/// execution, so `sandboxes` campaigns can finish backup/retirement while
/// `ScanPlan::moves == false`. Takes no lock.
pub async fn stopped_pending_target_sandboxes(
    exec: impl Executor<'_>,
    cid: CampaignId,
    by: SubstrateKind,
    excl: &[NodeId],
    after: Option<uuid::Uuid>,
    limit: u32,
) -> Result<StartedPendingTargetPage, DbError> {
    let lcs = [SandboxLifecycle::Stopped.as_str()];
    let mode = PendingTargetMode {
        lifecycles: &lcs,
        require_started_run: false,
    };
    pending_target_sandboxes(exec, cid, by, mode, excl, after, limit).await
}

struct PendingTargetMode<'a> {
    lifecycles: &'a [&'a str],
    require_started_run: bool,
}

async fn pending_target_sandboxes(
    executor: impl Executor<'_>,
    campaign_id: CampaignId,
    managed_by: SubstrateKind,
    mode: PendingTargetMode<'_>,
    excluded_nodes: &[NodeId],
    after: Option<uuid::Uuid>,
    limit: u32,
) -> Result<StartedPendingTargetPage, DbError> {
    let leasing: Vec<&str> = CampaignPhase::ALL
        .iter()
        .filter(|p| p.leases())
        .map(|p| p.as_str())
        .collect();
    let excluded: Vec<uuid::Uuid> = excluded_nodes.iter().map(|n| n.as_uuid()).collect();
    let running = [
        SandboxLifecycle::Started.as_str(),
        SandboxLifecycle::Paused.as_str(),
    ];
    let terminal = [
        SandboxLifecycle::Failed.as_str(),
        SandboxLifecycle::Quarantined.as_str(),
    ];
    let (has_room, min_id) =
        min_uuid_after(after).map_or((false, uuid::Uuid::max()), |id| (true, id));
    let q = sqlx::query_as::<_, StartedPendingTargetRow>(sqlx::AssertSqlSafe(
        STARTED_PENDING_TARGET.as_str(),
    ));
    let q = q
        .bind(campaign_id)
        .bind(managed_by)
        .bind(mode.lifecycles)
        .bind(SandboxLifecycle::Stopped.as_str());
    let q = q
        .bind(ArtifactKind::Disk.as_str())
        .bind(ArtifactOrigin::Stop.as_str())
        .bind(SnapshotKind::Disk.as_str());
    let q = q
        .bind(SubjectKind::Sandbox.as_str())
        .bind(ItemPhase::Pending.as_str())
        .bind(SnapshotState::Ready.as_str());
    let q = q
        .bind(UNSTARTED_PREFIX)
        .bind(ItemPhase::InFlight.as_str())
        .bind(CampaignPhase::Completed.as_str());
    let q = q
        .bind(&excluded[..])
        .bind(&leasing[..])
        .bind(CampaignPhase::Canary.as_str());
    let q = q
        .bind(ItemPhase::Done.as_str())
        .bind(ItemPhase::Failed.as_str())
        .bind(i64::from(limit));
    let q = q
        .bind(TARGET_START_SETTLED)
        .bind(TARGET_START_SETTLED_PREFIX)
        .bind(TARGET_STARTING);
    let q = q
        .bind(TARGET_STARTING_PREFIX)
        .bind(mode.require_started_run)
        .bind(&running[..]);
    let q = q
        .bind(TARGET_START_FAILED_CLEANUP_PREFIX)
        .bind(TARGET_START_FAILED_RECOVERY_CLEANUP_PREFIX);
    let rows = q
        .bind(&terminal[..])
        .bind(min_id)
        .bind(has_room)
        .bind(STARTED_HOLD_PREFIX)
        .fetch_all(executor.into_sqlx())
        .await?;
    let Some(first) = rows.first() else {
        return Ok(StartedPendingTargetPage {
            gate_open: false,
            probed: 0,
            last_probed: None,
            items: Vec::new(),
        });
    };
    let (gate_open, probed, last_probed) = (
        first.gate_open,
        usize::try_from(first.probed_count).unwrap_or(0),
        first.last_probed,
    );
    let mut items = Vec::with_capacity(rows.len());
    for row in rows {
        let Some(sandbox_id) = row.matched_sandbox_id else {
            continue;
        };
        let sandbox = match (
            row.sandbox_present,
            row.lifecycle,
            row.lifecycle_changed_at,
            row.pinned_stop_disk,
            row.published,
            row.disk_has_execution,
        ) {
            (Some(true), Some(lc), Some(at), Some(pin), Some(pubd), Some(dexec)) => {
                let execution = CandidateRow {
                    sandbox_id,
                    execution_metadata: row.execution_metadata,
                    runtime: row.runtime,
                    runtime_version: row.runtime_version,
                    state_format_name: row.state_format_name,
                    state_format_version: row.state_format_version,
                };
                Some(
                    decode_subject_row(SubjectRow {
                        lifecycle: lc,
                        lifecycle_changed_at: at,
                        pinned_stop_disk: pin,
                        published: pubd,
                        disk_has_execution: dexec,
                        execution,
                        disk_execution_metadata: row.disk_execution_metadata,
                        disk_runtime: row.disk_runtime,
                        disk_runtime_version: row.disk_runtime_version,
                        disk_state_format_name: row.disk_state_format_name,
                        disk_state_format_version: row.disk_state_format_version,
                    })
                    .1,
                )
            }
            (Some(true), ..) => continue,
            _ => None,
        };
        let node_slots = row
            .remaining_node_slots
            .map(|s| u64::try_from(s).unwrap_or(0));
        let cluster_slots = row
            .remaining_cluster_slots
            .and_then(|s| u64::try_from(s).ok())
            .unwrap_or(0);
        items.push(StartedPendingTargetSandbox {
            sandbox_id,
            node_id: row.node_id,
            remaining_node_slots: node_slots,
            remaining_cluster_slots: cluster_slots,
            started_on_target: row.started_on_target.unwrap_or(false),
            starting_on_target: row.starting_on_target.unwrap_or(false),
            sandbox,
        });
    }
    Ok(StartedPendingTargetPage {
        gate_open,
        probed,
        last_probed,
        items,
    })
}
