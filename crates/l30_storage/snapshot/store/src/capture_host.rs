//! Capture-host evidence reads for full snapshots: the identity recorded at
//! capture, and the uploading node a snapshot without one falls back to.

use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;

/// Raw capture-host columns for a full snapshot.
#[derive(Clone, Debug, PartialEq)]
pub struct SnapshotCaptureHostRow {
    /// Raw string `execution_metadata->>'host_cpu'` from the snapshot row or an
    /// earlier ready backup of the same immutable artifact, unvalidated so the
    /// caller can log and ignore an out-of-band corrupt value instead of
    /// failing the restore.
    pub recorded_host_cpu: Option<String>,
    /// Kubernetes name of the uploading node when it can still stand in as the
    /// capturing host (unambiguous single uploader for this artifact and not a
    /// fork backup), if mapped.
    pub source_node_name: Option<String>,
    /// Snapshot timestamp in Unix seconds.
    pub snapshot_epoch_seconds: f64,
}

/// Evidence of which CPU captured the full snapshot stored at `storage_uri`.
///
/// Keyed by the exact URI rather than re-running a selector, because the
/// restore plan may come from a live pod's annotation. `None` when no full
/// snapshot of this sandbox has that location.
///
/// Only JSON string values in `execution_metadata->'host_cpu'` count as
/// recorded evidence, matching `SnapshotExecutionMetadata::host_cpu`. When the
/// matched row lacks a recorded string CPU, another ready backup of the same
/// immutable `(sandbox_id, local_artifact_id, artifact_kind)` supplies it if
/// one recorded it. The live uploading node fallback (`source_node_name`) is
/// withheld when another row for the same immutable artifact names a different
/// uploader, when the snapshot's recorded `generation` lacks a matching
/// `sandbox_k8s_executions` row on the uploader's node (covering reuploads
/// whose original row retention already pruned as well as executions pruned
/// after a later generation), or for fork snapshots.
pub async fn for_storage_uri(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    storage_uri: &str,
) -> Result<Option<SnapshotCaptureHostRow>, DbError> {
    let row: Option<(Option<String>, Option<String>, f64)> = sqlx::query_as(sql!(
        "WITH target AS (
             SELECT sn.id, sn.sandbox_id, sn.local_artifact_id, sn.artifact_kind,
                    sn.artifact_origin, sn.source_node_id, sn.generation, sn.timestamp,
                    CASE
                        WHEN jsonb_typeof(sn.execution_metadata->'host_cpu') = 'string'
                        THEN sn.execution_metadata->>'host_cpu'
                    END AS recorded_host_cpu
               FROM snapshots sn
               JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = sn.id
              WHERE sn.sandbox_id = $1
                AND sn.type = 'full'
                AND ssl.storage_connection_string = $2
              ORDER BY sn.timestamp DESC, sn.id DESC
              LIMIT 1
         )
         SELECT COALESCE(
                    t.recorded_host_cpu,
                    CASE
                        WHEN t.local_artifact_id IS NOT NULL THEN (
                            SELECT sib.execution_metadata->>'host_cpu'
                              FROM snapshots sib
                             WHERE sib.sandbox_id = t.sandbox_id
                               AND sib.local_artifact_id = t.local_artifact_id
                               AND sib.artifact_kind = t.artifact_kind
                               AND sib.state = 'ready'
                               AND jsonb_typeof(sib.execution_metadata->'host_cpu') = 'string'
                             ORDER BY sib.timestamp ASC, sib.id ASC
                             LIMIT 1
                        )
                    END
                ),
                CASE
                    WHEN t.source_node_id IS NOT NULL
                     AND (t.artifact_origin IS NULL OR t.artifact_origin <> 'fork')
                     AND (
                         t.generation IS NULL
                         OR ske.k8s_node_name = nk.k8s_node_name
                     )
                     AND (
                         t.local_artifact_id IS NULL
                         OR NOT EXISTS (
                             SELECT 1
                               FROM snapshots other
                              WHERE other.sandbox_id = t.sandbox_id
                                AND other.local_artifact_id = t.local_artifact_id
                                AND other.artifact_kind = t.artifact_kind
                                AND other.source_node_id IS DISTINCT FROM t.source_node_id
                         )
                     )
                    THEN nk.k8s_node_name
                END,
                EXTRACT(EPOCH FROM t.timestamp)::float8
           FROM target t
           LEFT JOIN node_k8s nk ON nk.node_id = t.source_node_id
           LEFT JOIN sandbox_k8s_executions ske
             ON ske.sandbox_id = t.sandbox_id
            AND ske.generation = t.generation"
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
