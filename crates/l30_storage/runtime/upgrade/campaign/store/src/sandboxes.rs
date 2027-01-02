//! Sandbox subjects: the reads a sandbox campaign's driver finds and
//! re-reads its sandboxes with. The kind-agnostic verbs record, lease and
//! finish their items ([`crate::insert_pending`], [`crate::lease_items`],
//! [`crate::finish_item`]).

mod fences;
mod pending_target;

use std::sync::LazyLock;

use pplx_space_node_model::SubstrateKind;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::SandboxLifecycle;
use pplx_space_sandbox_teardown::observed_states::publish_carries_execution;
use pplx_space_snapshot_model::{ArtifactKind, ArtifactOrigin, SnapshotKind, SnapshotState};
use pplx_space_sql_locator::sql;
use sqlx::types::Json;

#[cfg(test)]
pub(crate) use self::fences::{EXTERNAL_ACTIVATION_SINCE_SQL, EXTERNAL_STOP_SINCE_SQL};
pub use self::fences::{
    ExternalOperation, LIVE_CENSUS_MAX_AGE, LIVE_PLACEMENT_SETTLE, LiveExecutionEvidence,
    StoppedExecutionOwnership, external_activation_since, external_stop_since,
    stopped_execution_ownership,
};
#[cfg(test)]
pub(crate) use self::pending_target::STARTED_PENDING_TARGET;
pub use self::pending_target::{
    StartedPendingTargetPage, StartedPendingTargetSandbox, started_pending_target_sandboxes,
    stopped_pending_target_sandboxes,
};
pub use crate::direct::live_execution_evidence;
use crate::{CampaignId, ItemPhase, SubjectKind};

pub(crate) fn min_uuid_after(after: Option<uuid::Uuid>) -> Option<uuid::Uuid> {
    match after {
        None => Some(uuid::Uuid::nil()),
        Some(id) => id.as_u128().checked_add(1).map(uuid::Uuid::from_u128),
    }
}

pub(crate) use crate::items::receipts::{
    TARGET_START_FAILED_CLEANUP_PREFIX, TARGET_START_FAILED_RECOVERY_CLEANUP_PREFIX,
    TARGET_START_SETTLED, TARGET_START_SETTLED_PREFIX, TARGET_STARTING, TARGET_STARTING_PREFIX,
};

/// A sandbox a campaign may cover, with the execution it last published,
/// which says which environment it's on.
#[derive(Clone, Debug, PartialEq)]
pub struct SandboxCandidate {
    pub sandbox_id: uuid::Uuid,
    /// `sandbox_observed_states.execution_metadata`, unparsed.
    pub execution_metadata: Option<serde_json::Value>,
    pub runtime: Option<String>,
    pub runtime_version: Option<String>,
    pub state_format_name: Option<String>,
    pub state_format_version: Option<String>,
}

#[derive(sqlx::FromRow)]
pub(super) struct CandidateRow {
    pub(super) sandbox_id: uuid::Uuid,
    pub(super) execution_metadata: Option<Json<serde_json::Value>>,
    pub(super) runtime: Option<String>,
    pub(super) runtime_version: Option<String>,
    pub(super) state_format_name: Option<String>,
    pub(super) state_format_version: Option<String>,
}

impl From<CandidateRow> for SandboxCandidate {
    fn from(row: CandidateRow) -> Self {
        Self {
            sandbox_id: row.sandbox_id,
            execution_metadata: row.execution_metadata.map(|metadata| metadata.0),
            runtime: row.runtime,
            runtime_version: row.runtime_version,
            state_format_name: row.state_format_name,
            state_format_version: row.state_format_version,
        }
    }
}

/// Up to `limit` sandboxes after `after`, in id order, that `campaign_id`
/// has no item for yet, or only a skipped one with leases left of
/// `max_attempts`: rows of the `managed_by` substrate in one of `lifecycles`
/// whose node has published an execution for them, as a start's read of the
/// published execution requires ([`publish_carries_execution`]). A sandbox
/// whose published execution names an environment other than the campaign's
/// source is left out here, since it can't be on the source; the caller
/// attributes the rest (bound to the source, or unbound) through the catalog.
/// A page shorter than `limit` ends a pass. Takes no lock.
pub async fn sandbox_candidates(
    executor: impl Executor<'_>,
    campaign_id: CampaignId,
    managed_by: &str,
    lifecycles: &[SandboxLifecycle],
    after: Option<uuid::Uuid>,
    limit: u32,
    max_attempts: u64,
) -> Result<Vec<SandboxCandidate>, DbError> {
    let lifecycles: Vec<&str> = lifecycles
        .iter()
        .map(|lifecycle| lifecycle.as_str())
        .collect();
    // A string `environment` binds the record, as
    // `RecordedExecution::from_record` reads it; references parse only in
    // their canonical lowercase form, so comparing the text is comparing the
    // references.
    /// Built once: the evidence predicate is the only interpolation.
    static CANDIDATES: LazyLock<String> = LazyLock::new(|| {
        sql!(format!(
            "SELECT s.id AS sandbox_id, o.execution_metadata, o.runtime, o.runtime_version,
                    o.state_format_name, o.state_format_version
             FROM runtime_upgrade_campaigns c
             JOIN sandboxes s ON s.managed_by = $2
             JOIN sandbox_observed_states o ON o.sandbox_id = s.id
             WHERE c.id = $1
               AND s.lifecycle = ANY($3)
               AND ($4::uuid IS NULL OR s.id > $4)
               AND {}
               AND (jsonb_typeof(o.execution_metadata -> 'environment') IS DISTINCT FROM 'string'
                    OR o.execution_metadata ->> 'environment' = c.from_environment_ref)
               AND NOT EXISTS (
                   SELECT 1
                   FROM runtime_upgrade_items i
                   WHERE i.campaign_id = $1
                     AND i.subject_kind = $6
                     AND i.subject_id = s.id
                     AND (i.phase <> $7 OR i.attempts >= $8))
             ORDER BY s.id
             LIMIT $5",
            publish_carries_execution("o")
        ))
    });
    let rows = sqlx::query_as::<_, CandidateRow>(sqlx::AssertSqlSafe(CANDIDATES.as_str()))
        .bind(campaign_id)
        .bind(managed_by)
        .bind(&lifecycles)
        .bind(after)
        .bind(i64::from(limit))
        .bind(SubjectKind::Sandbox.as_str())
        .bind(ItemPhase::Skipped.as_str())
        .bind(i64::try_from(max_attempts).unwrap_or(i64::MAX))
        .fetch_all(executor.into_sqlx())
        .await?;
    Ok(rows.into_iter().map(SandboxCandidate::from).collect())
}

/// One bounded source-probe window returned by [`force_restart_candidates`].
#[derive(Clone, Debug, PartialEq)]
pub struct ForceRestartCandidatePage {
    /// Raw `sandboxes` rows examined in this `limit` ID window (`0..=limit`), matched or not.
    pub probed: usize,
    /// Greatest `sandboxes.id` in this `limit` window (`None` when `probed == 0`); `probed < limit` ends a pass.
    pub last_probed: Option<uuid::Uuid>,
    /// Unenrolled (or retry-eligible `skipped`) source candidates in the window, ordered by `sandbox_id`.
    pub candidates: Vec<ForceRestartCandidate>,
}

/// A running, paused, or mid-transition sandbox a `sandbox_force_restarts` campaign may cover.
#[derive(Clone, Debug, PartialEq)]
pub struct ForceRestartCandidate {
    pub sandbox_id: uuid::Uuid,
    pub lifecycle: String,
    /// Published execution when present ([`publish_carries_execution`]); `None` if unpublished or pruned.
    pub execution: Option<SandboxCandidate>,
}

#[derive(sqlx::FromRow)]
struct ForceRestartCandidateRow {
    probed_count: i64,
    last_probed: Option<uuid::Uuid>,
    matched_sandbox_id: Option<uuid::Uuid>,
    lifecycle: Option<String>,
    published: Option<bool>,
    execution_metadata: Option<Json<serde_json::Value>>,
    runtime: Option<String>,
    runtime_version: Option<String>,
    state_format_name: Option<String>,
    state_format_version: Option<String>,
}

// `source_window` is `MATERIALIZED` over raw `sandboxes_pkey` order (`s.id >= $8`,
// where `$8` is `Uuid::nil()` on the first page or `after + 1` on keyset pages)
// before filtering `managed_by` or `lifecycle`, joining `sandbox_observed_states`,
// or probing `runtime_upgrade_items`: Postgres touches at most `$4` primary-key
// entries per call even across sparse prefixes of stopped sandboxes, while
// `window_summary` advances `(probed_count, last_probed)` past filtered rows.
pub(crate) static FORCE_RESTART_CANDIDATES: LazyLock<String> = LazyLock::new(|| {
    sql!(format!(
        "WITH campaign_source AS (SELECT c.from_environment_ref FROM runtime_upgrade_campaigns c WHERE c.id = $1),
         source_window AS MATERIALIZED (
             SELECT s.id, s.managed_by, s.lifecycle FROM sandboxes s
             WHERE EXISTS (SELECT 1 FROM campaign_source) AND s.id >= $8 ORDER BY s.id LIMIT $4
         ),
         window_summary AS (
             SELECT count(*)::bigint AS probed_count,
                    (SELECT sw_last.id FROM source_window sw_last ORDER BY sw_last.id DESC LIMIT 1) AS last_probed
             FROM source_window
         ),
         matched_candidates AS (
             SELECT sw.id AS matched_sandbox_id, sw.lifecycle, COALESCE(obs.published, FALSE) AS published,
                    obs.execution_metadata, obs.runtime, obs.runtime_version, obs.state_format_name, obs.state_format_version
             FROM source_window sw CROSS JOIN campaign_source cs
             LEFT JOIN LATERAL (
                 SELECT 1 AS enrolled FROM runtime_upgrade_items i
                 WHERE i.campaign_id = $1 AND i.subject_kind = $5 AND i.subject_id = sw.id AND (i.phase <> $6 OR i.attempts >= $7) LIMIT 1
             ) blk ON sw.managed_by = $2 AND sw.lifecycle = ANY($3)
             LEFT JOIN LATERAL (
                 SELECT {} AS published, o.execution_metadata, o.runtime, o.runtime_version, o.state_format_name, o.state_format_version
                 FROM sandbox_observed_states o WHERE o.sandbox_id = sw.id LIMIT 1
             ) obs ON sw.managed_by = $2 AND sw.lifecycle = ANY($3) AND blk.enrolled IS NULL
             WHERE sw.managed_by = $2 AND sw.lifecycle = ANY($3) AND blk.enrolled IS NULL
               AND (jsonb_typeof(obs.execution_metadata -> 'environment') IS DISTINCT FROM 'string'
                    OR obs.execution_metadata ->> 'environment' = cs.from_environment_ref)
         )
         SELECT ws.probed_count, ws.last_probed, mc.matched_sandbox_id, mc.lifecycle, mc.published,
                mc.execution_metadata, mc.runtime, mc.runtime_version, mc.state_format_name, mc.state_format_version
         FROM window_summary ws LEFT JOIN matched_candidates mc ON TRUE ORDER BY mc.matched_sandbox_id",
        publish_carries_execution("o")
    ))
});

/// Probe up to `limit` `sandboxes` rows after `after` in id order, filtering
/// the window to `managed_by` sandboxes in `lifecycles` whose published
/// execution isn't bound to another environment and returning `(probed,
/// last_probed)` plus eligible rows `campaign_id` hasn't enrolled yet (or only
/// `skipped` with attempts below `max_attempts`). `source_window` bounds the
/// raw `sandboxes_pkey` walk to `limit` rows before filtering or joins;
/// `probed < limit` ends a pass. Takes no lock.
pub async fn force_restart_candidates(
    executor: impl Executor<'_>,
    campaign_id: CampaignId,
    managed_by: SubstrateKind,
    lifecycles: &[SandboxLifecycle],
    after: Option<uuid::Uuid>,
    limit: u32,
    max_attempts: u64,
) -> Result<ForceRestartCandidatePage, DbError> {
    let empty = || ForceRestartCandidatePage {
        probed: 0,
        last_probed: None,
        candidates: Vec::new(),
    };
    let (Some(min_id), false) = (min_uuid_after(after), limit == 0) else {
        return Ok(empty());
    };
    let lifecycles: Vec<&str> = lifecycles
        .iter()
        .copied()
        .map(SandboxLifecycle::as_str)
        .collect();
    let max_attempts = i64::try_from(max_attempts).unwrap_or(i64::MAX);
    let q = sqlx::query_as::<_, ForceRestartCandidateRow>(sqlx::AssertSqlSafe(
        FORCE_RESTART_CANDIDATES.as_str(),
    ));
    let q = q
        .bind(campaign_id)
        .bind(managed_by)
        .bind(&lifecycles)
        .bind(i64::from(limit));
    let rows = q
        .bind(SubjectKind::Sandbox.as_str())
        .bind(ItemPhase::Skipped.as_str())
        .bind(max_attempts)
        .bind(min_id)
        .fetch_all(executor.into_sqlx())
        .await?;
    let Some(first) = rows.first() else {
        return Ok(empty());
    };
    let probed = usize::try_from(first.probed_count).unwrap_or(0);
    let last_probed = first.last_probed;
    let mut candidates = Vec::with_capacity(rows.len());
    for row in rows {
        let (Some(sandbox_id), Some(lifecycle), Some(published)) =
            (row.matched_sandbox_id, row.lifecycle, row.published)
        else {
            continue;
        };
        let execution = CandidateRow {
            sandbox_id,
            execution_metadata: row.execution_metadata,
            runtime: row.runtime,
            runtime_version: row.runtime_version,
            state_format_name: row.state_format_name,
            state_format_version: row.state_format_version,
        };
        candidates.push(ForceRestartCandidate {
            sandbox_id,
            lifecycle,
            execution: published.then(|| execution.into()),
        });
    }
    Ok(ForceRestartCandidatePage {
        probed,
        last_probed,
        candidates,
    })
}

/// A leased sandbox as it is now: its lifecycle, `lifecycle_changed_at`,
/// whether it's `'stopped'` pinned to a `'ready'` `'disk'`/`'stop'` artifact,
/// and the execution published or recorded on that stop disk.
#[derive(Clone, Debug, PartialEq)]
pub struct SubjectSandbox {
    pub lifecycle: String,
    pub lifecycle_changed_at: time::OffsetDateTime,
    pub pinned_stop_disk: bool,
    /// Published execution when present ([`publish_carries_execution`]).
    pub execution: Option<SandboxCandidate>,
    /// Execution recorded on the pinned `'ready'` `'disk'`/`'stop'` snapshot when present.
    pub stop_disk_execution: Option<SandboxCandidate>,
}

impl SubjectSandbox {
    /// Any execution recorded on a pinned stop disk, else the node's published execution.
    pub fn effective_execution(&self) -> Option<&SandboxCandidate> {
        self.stop_disk_execution
            .as_ref()
            .or(self.execution.as_ref())
    }
}

#[derive(sqlx::FromRow)]
pub(super) struct SubjectRow {
    pub(super) lifecycle: String,
    pub(super) lifecycle_changed_at: time::OffsetDateTime,
    pub(super) pinned_stop_disk: bool,
    pub(super) published: bool,
    pub(super) disk_has_execution: bool,
    #[sqlx(flatten)]
    pub(super) execution: CandidateRow,
    pub(super) disk_execution_metadata: Option<Json<serde_json::Value>>,
    pub(super) disk_runtime: Option<String>,
    pub(super) disk_runtime_version: Option<String>,
    pub(super) disk_state_format_name: Option<String>,
    pub(super) disk_state_format_version: Option<String>,
}

/// `sandbox_id`'s lifecycle, stop-disk pin state, and published or pinned-disk
/// execution, or `None` once its `sandboxes` row is gone. A deleted sandbox's
/// row is kept for a while with lifecycle `deleted`, which this reads as it is.
/// Takes no lock.
pub async fn subject_sandbox(
    executor: impl Executor<'_>,
    sandbox_id: uuid::Uuid,
) -> Result<Option<SubjectSandbox>, DbError> {
    static SUBJECT: LazyLock<String> = LazyLock::new(|| {
        sql!(format!(
            "SELECT s.lifecycle, s.lifecycle_changed_at, (disk.id IS NOT NULL) AS pinned_stop_disk,
                    {} AS published, (disk.id IS NOT NULL AND {}) AS disk_has_execution, s.id AS sandbox_id,
                    o.execution_metadata, o.runtime, o.runtime_version, o.state_format_name, o.state_format_version,
                    disk.execution_metadata AS disk_execution_metadata, disk.runtime AS disk_runtime,
                    disk.runtime_version AS disk_runtime_version, disk.state_format_name AS disk_state_format_name,
                    disk.state_format_version AS disk_state_format_version
             FROM sandboxes s LEFT JOIN sandbox_observed_states o ON o.sandbox_id = s.id
             LEFT JOIN LATERAL (
                 SELECT sn.id, sn.execution_metadata, sn.runtime, sn.runtime_version, sn.state_format_name, sn.state_format_version
                 FROM snapshots sn
                 WHERE s.lifecycle = $2 AND s.current_local_artifact_id IS NOT NULL
                   AND s.current_local_artifact_kind = $3 AND s.current_local_artifact_origin = $4
                   AND sn.sandbox_id = s.id AND sn.local_artifact_id = s.current_local_artifact_id
                   AND sn.type = $5 AND sn.state = $6 AND sn.artifact_kind = $3 AND sn.artifact_origin = $4
                 ORDER BY sn.timestamp DESC, sn.id DESC LIMIT 1
             ) disk ON TRUE WHERE s.id = $1",
            publish_carries_execution("o"),
            publish_carries_execution("disk"),
        ))
    });
    let row = sqlx::query_as::<_, SubjectRow>(sqlx::AssertSqlSafe(SUBJECT.as_str()))
        .bind(sandbox_id)
        .bind(SandboxLifecycle::Stopped.as_str())
        .bind(ArtifactKind::Disk.as_str())
        .bind(ArtifactOrigin::Stop.as_str())
        .bind(SnapshotKind::Disk.as_str())
        .bind(SnapshotState::Ready.as_str())
        .fetch_optional(executor.into_sqlx())
        .await?;
    Ok(row.map(|row| decode_subject_row(row).1))
}

pub(super) fn decode_subject_row(row: SubjectRow) -> (uuid::Uuid, SubjectSandbox) {
    let sandbox_id = row.execution.sandbox_id;
    let stop_disk_execution = row.disk_has_execution.then(|| SandboxCandidate {
        sandbox_id,
        execution_metadata: row.disk_execution_metadata.map(|metadata| metadata.0),
        runtime: row.disk_runtime,
        runtime_version: row.disk_runtime_version,
        state_format_name: row.disk_state_format_name,
        state_format_version: row.disk_state_format_version,
    });
    (
        sandbox_id,
        SubjectSandbox {
            lifecycle: row.lifecycle,
            lifecycle_changed_at: row.lifecycle_changed_at,
            pinned_stop_disk: row.pinned_stop_disk,
            execution: row.published.then(|| row.execution.into()),
            stop_disk_execution,
        },
    )
}
