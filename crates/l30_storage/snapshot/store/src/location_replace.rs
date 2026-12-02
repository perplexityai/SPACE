//! Moving a `ready` suspend snapshot to a new storage location.

use std::sync::LazyLock;

use pplx_space_accounts::OrgId;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_portability::no_newer_full_snapshot;
use pplx_space_snapshot_model::SnapshotId;
use pplx_space_sql_locator::sql;
use uuid::Uuid;

use crate::storage_location::attached_prefix_conflict;

const ARCHIVE_FAILURE_COOLDOWN_HOURS: i32 = 24;

#[derive(sqlx::FromRow)]
pub struct ArchiveCandidate {
    pub org_id: OrgId,
    pub sandbox_id: SandboxId,
    pub snapshot_id: SnapshotId,
    pub location_id: Uuid,
    pub source_uri: String,
    pub base_uri: String,
}

/// A candidate on ordinary managed S3 whose suspend path still belongs to its current base.
pub async fn archive_candidate(
    tx: impl Executor<'_>,
    idle_days: i32,
    bucket: &str,
    managed_by: &str,
    excluded_orgs: &[Uuid],
    only: Option<SandboxId>,
) -> Result<Option<ArchiveCandidate>, DbError> {
    static QUERY: LazyLock<String> = LazyLock::new(|| {
        let newest = no_newer_full_snapshot("s", "sn");
        let prefix_conflict = attached_prefix_conflict("l.id", "l.storage_connection_string");
        sql!(format!(
            "SELECT s.org_id, s.id AS sandbox_id, sn.id AS snapshot_id, l.id AS location_id,
                    l.storage_connection_string AS source_uri, o.snapshot_base_object_storage_uri AS base_uri
               FROM sandboxes s JOIN organizations o ON o.id = s.org_id
               JOIN snapshots sn ON sn.sandbox_id = s.id AND sn.org_id = s.org_id
               JOIN snapshot_storage_locations l ON l.snapshot_id = sn.id AND l.org_id = s.org_id
               CROSS JOIN LATERAL (SELECT rtrim(split_part(o.snapshot_base_object_storage_uri, '?', 1), '/') AS path,
                                           substring(o.snapshot_base_object_storage_uri from '[?](.*)$') AS params) base
              WHERE s.lifecycle = 'suspended' AND s.managed_by = $3 AND ($5::uuid IS NULL OR s.id = $5)
                AND s.restore_lease_token IS NULL AND s.active_node_id IS NULL
                AND s.target_node_id IS NULL AND s.evacuation_restore_target IS NULL
                AND NOT EXISTS (SELECT 1 FROM sandbox_k8s_executions e WHERE e.sandbox_id = s.id AND e.active)
                AND s.lifecycle_changed_at < NOW() - make_interval(days => $1)
                AND GREATEST(s.last_used_at, s.lifecycle_changed_at) < NOW() - make_interval(days => $1)
                AND s.org_id <> ALL($4)
                AND sn.state = 'ready' AND sn.type = 'full' AND sn.artifact_kind = 'full'
                AND sn.artifact_origin = 'suspend' AND {newest}
                AND l.orphaned_at IS NULL
                AND starts_with(base.path || '/', 's3://' || $2 || '/')
                AND base.params ~ '^region=[a-z0-9-]+$'
                AND substring(l.storage_connection_string from '[?](.*)$') = base.params
                AND starts_with(split_part(l.storage_connection_string, '?', 1), base.path || '/suspend_snapshots/')
                AND NOT EXISTS (SELECT 1 FROM snapshot_storage_location_encrypted_fields WHERE snapshot_storage_location_id = l.id)
                AND NOT EXISTS (SELECT 1 FROM org_master_keys WHERE org_id = s.org_id AND retired_at IS NULL)
                AND NOT EXISTS (
                    SELECT 1 FROM public_operations op
                     WHERE op.org_id = s.org_id AND op.target_type = 'sandbox'
                       AND op.target_id = 'sbx_' || s.id::text AND op.state IN ('queued', 'running')
                )
                AND NOT EXISTS (
                    SELECT 1 FROM public_operations op
                     WHERE op.org_id = s.org_id AND op.target_type = 'sandbox'
                       AND op.target_id = 'sbx_' || s.id::text AND op.kind = 'archive_sandbox'
                       AND op.state IN ('failed', 'canceled', 'expired')
                       AND op.created_at > NOW() - make_interval(hours => $6)
                )
                AND NOT EXISTS (
                    SELECT 1 FROM public_operations op WHERE op.kind = 'fork_sandbox'
                       AND op.target_id IN (s.id::text, 'sbx_' || s.id::text)
                       AND op.state IN ('queued', 'running')
                )
                AND NOT {prefix_conflict}
              ORDER BY s.lifecycle_changed_at, s.id LIMIT 1"
        ))
    });
    Ok(sqlx::query_as(sqlx::AssertSqlSafe(QUERY.as_str()))
        .bind(idle_days)
        .bind(bucket)
        .bind(managed_by)
        .bind(excluded_orgs)
        .bind(only)
        .bind(ARCHIVE_FAILURE_COOLDOWN_HOURS)
        .fetch_optional(tx.into_sqlx())
        .await?)
}

/// Whether `snapshot_id` is a `ready` full suspend snapshot with no newer or
/// equally old full snapshot of its sandbox in any state, that both suspend
/// restore selectors would pick.
pub async fn is_newest_ready_suspend(
    executor: impl Executor<'_>,
    snapshot_id: SnapshotId,
) -> Result<bool, DbError> {
    static QUERY: LazyLock<String> = LazyLock::new(|| {
        let newest = no_newer_full_snapshot("s", "sn");
        sql!(format!(
            "SELECT EXISTS (
                 SELECT 1
                   FROM snapshots sn
                   JOIN sandboxes s ON s.id = sn.sandbox_id
                  WHERE sn.id = $1
                    AND sn.state = 'ready'
                    AND sn.type = 'full'
                    AND sn.artifact_kind = 'full'
                    AND sn.artifact_origin = 'suspend'
                    AND {newest}
                    -- Conservatively inside a later restore retry's source
                    -- window, and not tied with a full sibling.
                    AND (s.placement_changed_at IS NULL OR sn.timestamp >= s.placement_changed_at)
                    AND (s.current_local_artifact_id IS NULL OR sn.local_artifact_id IS NOT NULL)
                    AND NOT EXISTS (
                        SELECT 1 FROM snapshots tie
                         WHERE tie.sandbox_id = s.id AND tie.type = 'full'
                           AND tie.timestamp = sn.timestamp AND tie.id <> sn.id
                    )
             )"
        ))
    });
    Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(QUERY.as_str()))
        .bind(snapshot_id)
        .fetch_one(executor.into_sqlx())
        .await?)
}

/// Orphan live location `old` (id, route) of `snapshot_id` and attach `new`
/// with the snapshot's org; `false`, writing nothing, when `old`
/// is not live. The caller holds the snapshot and location locks.
pub async fn replace_location<C>(
    tx: &mut C,
    snapshot_id: SnapshotId,
    old: (Uuid, &str),
    new: (Uuid, &str),
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    // Two statements: `UNIQUE (snapshot_id)` admits the new row only after
    // the old one lets go of the snapshot.
    let orphaned = sqlx::query(sql!(
        "UPDATE snapshot_storage_locations
            SET snapshot_id = NULL,
                orphaned_at = NOW()
          WHERE id = $1
            AND snapshot_id = $2
            AND storage_connection_string = $3
            AND orphaned_at IS NULL"
    ))
    .bind(old.0)
    .bind(snapshot_id)
    .bind(old.1)
    .execute((&mut *tx).into_sqlx())
    .await?
    .rows_affected();
    if orphaned != 1 {
        return Ok(false);
    }
    sqlx::query(sql!(
        "INSERT INTO snapshot_storage_locations
             (id, snapshot_id, storage_connection_string, org_id)
         SELECT $1, sn.id, $3, sn.org_id
           FROM snapshots sn
          WHERE sn.id = $2"
    ))
    .bind(new.0)
    .bind(snapshot_id)
    .bind(new.1)
    .execute(tx.into_sqlx())
    .await?;
    Ok(true)
}
