//! Capture-host evidence reads for full snapshots: the identity recorded at
//! capture, and the uploading node a snapshot without one falls back to.

use std::sync::LazyLock;

use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_portability::newest_suspend_snapshot_activity_current;
use pplx_space_sql_locator::sql;

/// Raw capture-host columns for a full snapshot.
#[derive(Clone, Debug, PartialEq)]
pub struct SnapshotCaptureHostRow {
    /// Raw `execution_metadata->>'host_cpu'`, unvalidated so the caller can log
    /// and ignore an out-of-band corrupt value instead of failing the restore.
    pub recorded_host_cpu: Option<String>,
    /// Kubernetes name of the node that uploaded the snapshot, if mapped.
    pub source_node_name: Option<String>,
    /// Snapshot timestamp in Unix seconds.
    pub snapshot_epoch_seconds: f64,
}

static ACTIVITY_CURRENT_MARKERLESS_SQL: LazyLock<String> = LazyLock::new(|| {
    let activity_current = newest_suspend_snapshot_activity_current("s");
    sql!(format!(
        "SELECT ssl.storage_connection_string, sn.execution_metadata->>'host_cpu',
                nk.k8s_node_name, EXTRACT(EPOCH FROM sn.timestamp)::float8
           FROM sandboxes s
           JOIN snapshots sn ON sn.sandbox_id = s.id
           JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = sn.id
           LEFT JOIN node_k8s nk ON nk.node_id = sn.source_node_id
          WHERE s.id = $1
            AND s.current_local_artifact_id IS NULL
            -- A restore under way can publish an artifact of its own
            -- (a failed branch). The restore retry selector skips such
            -- rows; this refuses to redirect at all while one exists.
            AND NOT (
                s.lifecycle = 'restoring'
                AND EXISTS (
                    SELECT 1
                      FROM snapshots later
                     WHERE later.sandbox_id = s.id
                       AND later.type = 'full'
                       AND later.timestamp >= s.lifecycle_changed_at
                )
            )
            AND ssl.orphaned_at IS NULL
            AND sn.type = 'full'
            AND sn.state = 'ready'
            -- A newer full snapshot still uploading, or failed, may hold
            -- later state, so it blocks falling back to an older ready
            -- one. Stricter than the restore retry selector, which
            -- ignores some failed retries; stricter only withholds the
            -- redirect.
            AND NOT EXISTS (
                SELECT 1
                  FROM snapshots newer
                 WHERE newer.sandbox_id = s.id
                   AND newer.type = 'full'
                   AND newer.state <> 'ready'
                   AND newer.timestamp > sn.timestamp
            )
            AND {activity_current}
          -- The fragment's EXISTS proves some snapshot covers the
          -- activity clocks with no other kind of full snapshot tying
          -- or beating it, so the newest ready full row selected here
          -- is a suspend (or legacy) snapshot at least that new.
          ORDER BY sn.timestamp DESC
          LIMIT 1"
    ))
});

/// Evidence of which CPU captured the full snapshot stored at `storage_uri`.
///
/// Keyed by the exact URI rather than re-running a selector, because the
/// restore plan may come from a live pod's annotation. `None` when no full
/// snapshot of this sandbox has that location.
pub async fn for_storage_uri(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    storage_uri: &str,
) -> Result<Option<SnapshotCaptureHostRow>, DbError> {
    let row: Option<(Option<String>, Option<String>, f64)> = sqlx::query_as(sql!(
        "SELECT sn.execution_metadata->>'host_cpu', nk.k8s_node_name,
                EXTRACT(EPOCH FROM sn.timestamp)::float8
           FROM snapshots sn
           JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = sn.id
           LEFT JOIN node_k8s nk ON nk.node_id = sn.source_node_id
          WHERE sn.sandbox_id = $1
            AND sn.type = 'full'
            AND ssl.storage_connection_string = $2
          ORDER BY sn.timestamp DESC
          LIMIT 1"
    ))
    .bind(sandbox_id)
    .bind(storage_uri)
    .fetch_optional(executor.into_sqlx())
    .await?;
    Ok(row.map(
        |(recorded_host_cpu, source_node_name, snapshot_epoch_seconds)| SnapshotCaptureHostRow {
            recorded_host_cpu,
            source_node_name,
            snapshot_epoch_seconds,
        },
    ))
}

/// The newest ready full snapshot of a markerless sandbox when restoring from
/// it provably covers the recorded activity clocks
/// ([`newest_suspend_snapshot_activity_current`]), and for a `restoring` row no
/// full snapshot postdates `lifecycle_changed_at`.
///
/// The proof is only sound while no runtime can change the sandbox's state;
/// the caller establishes that before calling. The placement clock is
/// deliberately not consulted so a failed cross-node restore that bumped
/// `placement_changed_at` can still redirect off an incompatible host.
pub async fn activity_current_markerless(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<Option<(String, SnapshotCaptureHostRow)>, DbError> {
    let row: Option<(String, Option<String>, Option<String>, f64)> = sqlx::query_as(
        sqlx::AssertSqlSafe(ACTIVITY_CURRENT_MARKERLESS_SQL.as_str()),
    )
    .bind(sandbox_id)
    .fetch_optional(executor.into_sqlx())
    .await?;
    Ok(row.map(
        |(storage_uri, recorded_host_cpu, source_node_name, snapshot_epoch_seconds)| {
            (
                storage_uri,
                SnapshotCaptureHostRow {
                    recorded_host_cpu,
                    source_node_name,
                    snapshot_epoch_seconds,
                },
            )
        },
    ))
}
