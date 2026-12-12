//! Cluster-wide coverage query for retiring an environment's checkpoint memory.
//!
//! Retiring an environment's memory makes every subsequent restore of that
//! environment drop its checkpoint memory inline rather than booting the old
//! runtime, so the drop has no row to skip: before retirement commits, every
//! runnable sandbox attributed to the environment must either already boot on a
//! surviving environment or satisfy the preconditions restore-time memory drop
//! requires.

use std::sync::LazyLock;

use pplx_space_node_model::SubstrateKind;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_portability::{
    failed_repair_revert_eligibility, no_newer_full_snapshot,
    restore_retry_source_snapshot_is_current, restore_retry_suspended_revert_snapshot_exists,
    snapshot_is_current_local_artifact,
};
use pplx_space_sandbox_teardown::observed_states::publish_carries_execution;
use pplx_space_sql_locator::sql;

use super::{FULL_SUSPEND_PIN, UNPLACED, durable_copy, newest_full_snapshot};

/// The node checks: neither the placement's node nor the node of the newest
/// execution that names one has a `node_k8s` mapping, and an execution names a
/// node.
const NODE_GONE: &str = "NOT EXISTS (
                SELECT 1 FROM node_k8s nk WHERE nk.node_id = s.target_node_id
            )
            AND EXISTS (
                SELECT 1
                  FROM sandbox_k8s_executions ske
                 WHERE ske.sandbox_id = s.id
                   AND ske.k8s_node_name IS NOT NULL
            )
            AND NOT EXISTS (
                SELECT 1
                  FROM node_k8s nk
                 WHERE nk.k8s_node_name = (
                     SELECT ske.k8s_node_name
                       FROM sandbox_k8s_executions ske
                      WHERE ske.sandbox_id = s.id
                        AND ske.k8s_node_name IS NOT NULL
                      ORDER BY ske.generation DESC
                      LIMIT 1
                 )
            )";

/// Which object-store `endpoint=` overrides restore-time memory drop accepts on
/// `snapshot_storage_locations.storage_connection_string`.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum MemoryDropEndpointPolicy {
    /// Reject any `endpoint=` query parameter on the snapshot URI.
    #[default]
    DefaultEndpoints,
    /// Allow `https://` `endpoint=` overrides (`SPACE_MEMORY_DROP_ALLOW_ENDPOINT_OVERRIDES`).
    AllowHttpsOverrides,
    /// Allow any `endpoint=` override, including plain `http://`
    /// (`SPACE_MEMORY_DROP_ALLOW_PLAINTEXT_ENDPOINTS`).
    AllowPlaintextEndpoints,
}

impl MemoryDropEndpointPolicy {
    const fn allows_https_overrides(self) -> bool {
        matches!(
            self,
            Self::AllowHttpsOverrides | Self::AllowPlaintextEndpoints
        )
    }

    const fn allows_plaintext_endpoints(self) -> bool {
        matches!(self, Self::AllowPlaintextEndpoints)
    }
}

/// Whether restore-time memory drop covers checkpoint rows (`needs_droppable_pin`)
/// whose source node is still registered in `node_k8s`. Flipped once the restore
/// request names the pinned artifact so a source node can't boot local
/// old-runtime memory instead of the disk artifact; live, `stopped`, and
/// active-lease `restoring` rows still wait for drain or runtime upgrade.
pub const COVERS_NODE_HELD_ROWS: bool = false;

/// Whether restore-time memory drop covers volume-encrypted sandboxes.
/// Flipped once the encrypted disk-only projection lands.
pub const COVERS_ENCRYPTED_ROWS: bool = false;

/// Aggregated runnable non-already-dropped sandbox rows grouped by recorded
/// execution metadata and memory-drop eligibility dimensions.
#[derive(Clone, Debug, Eq, PartialEq, sqlx::FromRow)]
pub struct MemoryDropCoverageGroup {
    /// Execution metadata JSON from the restore-source snapshot, `stopped` disk
    /// artifact, observation, or in-flight snapshot fallback that binds this
    /// group, or `None` when none of those carry metadata.
    pub execution_metadata: Option<serde_json::Value>,
    /// Runtime name recorded on the binding snapshot or observation, if any.
    pub runtime: Option<String>,
    /// Runtime version recorded on the binding snapshot or observation, if any.
    pub runtime_version: Option<String>,
    /// State-format name recorded on the binding snapshot or observation, if any.
    pub state_format_name: Option<String>,
    /// State-format version recorded on the binding snapshot or observation, if any.
    pub state_format_version: Option<String>,
    /// Whether any binding source (`snapshots` or `sandbox_observed_states`)
    /// matched the row. Template releases are intentionally not consulted,
    /// because release twin tags share `(template_name, hash)` across old and
    /// new environments.
    pub recorded: bool,
    /// `s.managed_by = SubstrateKind::Kubernetes`.
    pub kubernetes: bool,
    /// `COALESCE(s.volume_encryption, FALSE)`.
    pub encrypted: bool,
    /// Unplaced `suspended`, lease-expired `restoring`, or repairable `failed`
    /// row whose last node is gone. A `restoring` row with a live restore lease
    /// is actively mid-restore and evaluates `false` so retirement waits for it.
    pub unplaced_on_gone_node: bool,
    /// Whether the row's next activation restores from a checkpoint (`suspended`,
    /// `restoring`, or repairable `failed`) and therefore can be converted by
    /// restore-time memory drop when it has a droppable pin.
    pub needs_droppable_pin: bool,
    /// Whether the row currently carries a revertable `full` `suspend` pin
    /// backed by a ready, unorphaned per-attempt S3 snapshot URI that is the
    /// newest full snapshot.
    pub droppable_pin: bool,
    /// Number of sandboxes in this group.
    #[sqlx(try_from = "i64")]
    pub sandboxes: u64,
}

static COVERAGE_QUERY: LazyLock<String> = LazyLock::new(|| {
    let marked = snapshot_is_current_local_artifact("s", "sn");
    let retry_source = restore_retry_source_snapshot_is_current("s", "sn");
    let safe_revert = restore_retry_suspended_revert_snapshot_exists("s");
    let newest_full = no_newer_full_snapshot("s", "sn");
    let newest_ignoring_failed = newest_full_snapshot();
    let durable = durable_copy();
    let repair = failed_repair_revert_eligibility("s");
    let (repairable, stale_marker) = (repair.eligible, repair.clear_marker);
    let sos_exec = publish_carries_execution("sos");
    let use_disk = format!(
        "stopped_disk.id IS NOT NULL AND (stopped_disk.execution_metadata ->> 'environment' IS NOT NULL OR NOT {sos_exec})"
    );
    let pick = |col: &str| {
        format!(
            "CASE WHEN snap.id IS NOT NULL THEN snap.{col}
                  WHEN {use_disk} THEN stopped_disk.{col}
                  WHEN {sos_exec} THEN sos.{col}
                  ELSE pending_snap.{col} END"
        )
    };
    let (b_meta, b_rt, b_rv, b_sfn, b_sfv) = (
        pick("execution_metadata"),
        pick("runtime"),
        pick("runtime_version"),
        pick("state_format_name"),
        pick("state_format_version"),
    );
    let lease_expired_now = "(s.restore_lease_expires_at IS NULL OR s.restore_lease_expires_at <= statement_timestamp())";
    let stopped_or_stopped_replacement = "(s.managed_by = $2 AND (s.lifecycle = 'stopped' OR (s.lifecycle = 'restoring' AND s.evacuation_restore_target IS NOT DISTINCT FROM 'stopped')))";
    let sn_cols = "sn.id, sn.execution_metadata, sn.runtime, sn.runtime_version, sn.state_format_name, sn.state_format_version";
    let ready_loc = "sn.state = 'ready' AND EXISTS (SELECT 1 FROM snapshot_storage_locations ssl WHERE ssl.snapshot_id = sn.id AND ssl.orphaned_at IS NULL)";
    let k8s_unplaced_pin = format!(
        "(s.evacuation_restore_target IS NULL AND s.lifecycle = 'suspended'
          AND ({marked} OR (s.current_local_artifact_id IS NULL
                            AND (s.placement_changed_at IS NULL OR sn.timestamp >= s.placement_changed_at))))
         OR (s.evacuation_restore_target IS NULL AND s.lifecycle = 'restoring' AND {retry_source})"
    );
    let k8s_failed_pin = format!(
        "s.lifecycle = 'failed' AND sos.sandbox_id IS NULL AND NOT live.execution
         AND {repairable} AND ({marked} OR s.current_local_artifact_id IS NULL OR {stale_marker})"
    );
    let needs_pin_row = "(s.lifecycle = 'suspended'
        OR (s.lifecycle = 'restoring' AND s.evacuation_restore_target IS DISTINCT FROM 'stopped')
        OR (s.lifecycle = 'failed' AND sos.sandbox_id IS NULL AND NOT live.execution))";
    sql!(format!(
        "SELECT binding.metadata AS execution_metadata,
                binding.runtime AS runtime,
                binding.runtime_version AS runtime_version,
                binding.state_format_name AS state_format_name,
                binding.state_format_version AS state_format_version,
                binding.recorded AS recorded,
                (s.managed_by = $2) AS kubernetes,
                COALESCE(s.volume_encryption, FALSE) AS encrypted,
                COALESCE((
                    (
                        s.lifecycle = 'suspended'
                        OR (
                            s.lifecycle = 'restoring'
                            AND s.evacuation_restore_target IS DISTINCT FROM 'stopped'
                            AND {lease_expired_now}
                        )
                        OR (s.lifecycle = 'failed' AND sos.sandbox_id IS NULL AND NOT live.execution)
                    )
                    AND {UNPLACED}
                    AND {NODE_GONE}
                ), FALSE) AS unplaced_on_gone_node,
                {needs_pin_row} AS needs_droppable_pin,
                COALESCE((
                    {FULL_SUSPEND_PIN}
                    AND (s.lifecycle <> 'failed' OR NOT ({stale_marker}))
                    AND (
                        s.lifecycle <> 'restoring'
                        OR (
                            s.evacuation_restore_target IS DISTINCT FROM 'stopped'
                            AND ({safe_revert})
                        )
                    )
                    AND COALESCE((
                        SELECT sn.execution_metadata IS NOT NULL
                           AND jsonb_typeof(sn.execution_metadata) = 'object'
                           AND ssl.storage_connection_string ~ (
                                   '^s3://[^/?]+/(?:[^?]*/)?'
                                   || s.id::text || '/' || sn.id::text
                                   || '/*\\?&*(?:(?:region=[^&]*|endpoint=[^&]*|path_style=(?:true|false))(?:&+(?:region=[^&]*|endpoint=[^&]*|path_style=(?:true|false)))*)?&*$'
                               )
                           AND ssl.storage_connection_string ~ '^[^?]*\\?(?:[^&]*&)*region='
                           AND (
                               ssl.storage_connection_string !~ '^[^?]*\\?(?:[^&]*&)*endpoint='
                               OR $4
                               OR (
                                   $3
                                   AND substring(
                                       ssl.storage_connection_string
                                       FROM '^[^?]*\\?(?:.*&)?endpoint=([^&]*)'
                                   ) ~* '^https://'
                               )
                           )
                          FROM snapshots sn
                          JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = sn.id
                         WHERE sn.sandbox_id = s.id
                           AND {durable}
                           AND (
                               s.lifecycle <> 'restoring'
                               OR s.lifecycle_changed_at IS NULL
                               OR sn.timestamp < s.lifecycle_changed_at
                           )
                           AND {newest_ignoring_failed}
                         ORDER BY sn.timestamp DESC, sn.id DESC, ssl.created_at DESC, ssl.id DESC
                         LIMIT 1
                    ), FALSE)
                ), FALSE) AS droppable_pin,
                COUNT(*) AS sandboxes
           FROM sandboxes s
           LEFT JOIN sandbox_observed_states sos
                  ON sos.sandbox_id = s.id
                 AND (s.lifecycle NOT IN ('suspended', 'restoring', 'failed')
                      OR (s.lifecycle = 'restoring'
                          AND s.evacuation_restore_target IS NOT DISTINCT FROM 'stopped')
                      OR (s.lifecycle = 'failed'
                          AND (sos.status IS DISTINCT FROM 'failed'
                               OR sos.pid IS NOT NULL
                               OR s.active_node_id IS NOT NULL)))
           -- `Start` on a `stopped` Kubernetes sandbox (or an evacuated
           -- `stopped` sandbox re-placing under `evacuation_restore_target =
           -- 'stopped'`) resolves the current ready `disk` snapshot's
           -- environment before falling back to the last published execution
           -- (`KubernetesSubstrate::stopped_environment`).
           LEFT JOIN LATERAL (
               SELECT {sn_cols}
                 FROM snapshots sn
                WHERE sn.sandbox_id = s.id
                  AND sn.local_artifact_id = s.current_local_artifact_id
                  AND sn.type = 'disk'
                  AND sn.state = 'ready'
                ORDER BY sn.timestamp DESC, sn.id DESC
                LIMIT 1
           ) stopped_disk ON {stopped_or_stopped_replacement}
           CROSS JOIN LATERAL (
               SELECT EXISTS (
                   SELECT 1
                     FROM sandbox_k8s_executions e
                    WHERE e.sandbox_id = s.id
                      AND (e.active OR e.pod_ip IS NOT NULL)
               ) AS execution
           ) live
           -- Primary restore-source selector matching `sandbox_population` and
           -- substrate restore selection, so a newer `failed`/`creating` retry
           -- snapshot never shadows an older ready `E0` checkpoint.
           LEFT JOIN LATERAL (
               SELECT {sn_cols}
                 FROM snapshots sn
                WHERE sn.sandbox_id = s.id
                  AND sn.type = 'full'
                  AND (
                      ((s.lifecycle = 'suspended'
                        OR (s.lifecycle = 'restoring'
                            AND s.evacuation_restore_target IS DISTINCT FROM 'stopped'))
                       AND (
                           (s.managed_by = $1 AND (s.lifecycle = 'suspended' OR {retry_source}))
                           OR (s.managed_by = $2
                               AND {ready_loc}
                               AND (
                                   (s.evacuation_restore_target IS NOT NULL
                                    AND ({marked} OR (s.current_local_artifact_id IS NULL AND {newest_full})))
                                   OR {k8s_unplaced_pin}
                               ))
                       ))
                      OR (s.managed_by = $2 AND {ready_loc} AND {k8s_failed_pin})
                  )
                ORDER BY sn.timestamp DESC, sn.id DESC
                LIMIT 1
           ) snap ON TRUE
           -- Fallback only when no ready restore-source snapshot and no
           -- observation exist, so an in-flight `creating` suspend on `E0` is
           -- still attributed to `E0` (`unpinned_or_not_ready`) instead of
           -- falling into `unattributed`.
           LEFT JOIN LATERAL (
               SELECT {sn_cols}
                 FROM snapshots sn
                WHERE sn.sandbox_id = s.id
                  AND sn.type = 'full'
                  AND (
                      (s.managed_by = $1 AND (
                          s.lifecycle = 'suspended'
                          OR (s.lifecycle = 'restoring'
                              AND s.evacuation_restore_target IS DISTINCT FROM 'stopped'
                              AND {retry_source})
                      ))
                      OR (s.managed_by = $2 AND (
                          (s.evacuation_restore_target IS NOT NULL
                           AND s.evacuation_restore_target IS DISTINCT FROM 'stopped'
                           AND s.lifecycle IN ('suspended', 'restoring')
                           AND ({marked} OR (s.current_local_artifact_id IS NULL AND {newest_full})))
                          OR {k8s_unplaced_pin}
                          OR ({k8s_failed_pin})
                      ))
                  )
                ORDER BY sn.timestamp DESC, sn.id DESC
                LIMIT 1
           ) pending_snap ON (snap.id IS NULL AND sos.sandbox_id IS NULL AND {needs_pin_row})
           CROSS JOIN LATERAL (
               SELECT {b_meta} AS metadata,
                      {b_rt} AS runtime,
                      {b_rv} AS runtime_version,
                      {b_sfn} AS state_format_name,
                      {b_sfv} AS state_format_version,
                      (
                          snap.id IS NOT NULL
                          OR stopped_disk.id IS NOT NULL
                          OR {sos_exec}
                          OR pending_snap.id IS NOT NULL
                      ) AS recorded
           ) binding
          WHERE s.lifecycle NOT IN ('deleted', 'deleting')
            AND NOT (
                s.lifecycle = 'suspended'
                AND s.current_local_artifact_kind IS NOT DISTINCT FROM 'disk'
            )
            AND (
                s.lifecycle <> 'failed'
                OR sos.sandbox_id IS NOT NULL
                OR live.execution
                OR (s.managed_by = $2 AND {repairable})
            )
          GROUP BY 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11"
    ))
});

/// Summarize runnable non-already-dropped sandboxes for an environment
/// memory-retirement coverage check.
pub async fn coverage_groups(
    executor: impl Executor<'_>,
    endpoint_policy: MemoryDropEndpointPolicy,
) -> Result<Vec<MemoryDropCoverageGroup>, DbError> {
    Ok(sqlx::query_as(sqlx::AssertSqlSafe(COVERAGE_QUERY.as_str()))
        .bind(SubstrateKind::Space)
        .bind(SubstrateKind::Kubernetes)
        .bind(endpoint_policy.allows_https_overrides())
        .bind(endpoint_policy.allows_plaintext_endpoints())
        .fetch_all(executor.into_sqlx())
        .await?)
}
