//! Reads of `sandboxes` that resolve what the Kubernetes substrate restores a
//! sandbox from: the unplaced restore plan of a `stopped` row and the disk
//! artifact a stopped evacuation is re-placed from, both by the node-drain
//! `evacuation_restore_target` marker, and the storage URIs the suspend and
//! stopped restore selectors load.
//!
//! The Kubernetes store keeps the rest of restore source selection: which
//! suspend snapshot a restore asks for, the node-name fallback, the
//! missing-mapping warning and the validation of a selected storage URI. The
//! reads here are plain reads: they take no lock, and run on the executor the
//! caller passes.

use pplx_space_accounts::NodeId;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::LocalArtifactId;

use std::sync::LazyLock;

use pplx_space_sandbox_portability::{
    fresh_ready_snapshot_exists, no_newer_full_snapshot, restore_retry_source_snapshot_is_current,
    snapshot_is_current_local_artifact,
};
use pplx_space_sql_locator::sql;

/// What [`restore_source_plan`] reads of one row: the two node-name
/// candidates, kept apart rather than `COALESCE`d, the placement's node id,
/// and whether a stopped evacuation has left the row unplaced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestoreSourcePlanRow {
    /// The Kubernetes node mapped to `COALESCE(target_node_id,
    /// active_node_id)`.
    pub mapped_name: Option<String>,
    /// The node the newest execution that named one ran on.
    pub execution_name: Option<String>,
    /// `COALESCE(target_node_id, active_node_id)`.
    pub placement_node_id: Option<NodeId>,
    /// The marker is `'stopped'` and `active_node_id` is NULL.
    pub stopped_evacuation_unplaced: bool,
}

/// Read the restore source of a `stopped` sandbox's row, for a restart that
/// may have to pin its pod to a node. `None` when no row exists.
///
/// Only `'stopped'` counts as the marker. The other two values belong to the
/// suspend → restore pipeline, which parks its rows in `suspended` and
/// resolves them through the storage-URI path; reading them here would refuse
/// restores that path already handles.
///
/// When it holds, the drain has released the node holding the copy, so the
/// node name beside it is not a restore source at all.
///
/// **`active_node_id IS NULL` is the load-bearing half, not a belt-and-braces
/// extra.** The marker alone says an evacuation was *claimed*, which is not the
/// same as finished, and a claim can outlive the drain that made it: an
/// operator's `:undrain` between the claim and the teardown leaves the row
/// `stopped`, marked, and still holding its rootfs — and **nothing clears that
/// marker**. Every writer that clears it requires a lifecycle change or a
/// lifecycle this row does not have (`suspending`, `suspended`, `restoring`),
/// and the drain reconciler never visits an undrained node again. Refusing on
/// the marker alone would therefore make `start` a permanent 503 for a sandbox
/// whose disk is sitting intact on a healthy node, with delete as the owner's
/// only exit. `active_node_id` alone, and not the placement `COALESCE`: a
/// re-placement with a target chosen and nothing active yet still has no local
/// copy anywhere.
pub async fn restore_source_plan(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<Option<RestoreSourcePlanRow>, DbError> {
    type Row = (Option<String>, Option<String>, Option<NodeId>, bool);
    let row: Option<Row> = sqlx::query_as(sql!(
        "SELECT (
                 SELECT nk.k8s_node_name
                   FROM node_k8s nk
                  WHERE nk.node_id = COALESCE(s.target_node_id, s.active_node_id)
             ) AS mapped_name,
             (
                 SELECT ske.k8s_node_name
                   FROM sandbox_k8s_executions ske
                  WHERE ske.sandbox_id = s.id
                    AND ske.k8s_node_name IS NOT NULL
                  ORDER BY ske.generation DESC
                  LIMIT 1
             ) AS execution_name,
             COALESCE(s.target_node_id, s.active_node_id) AS placement_node_id,
             -- `active_node_id` alone, deliberately, and *not* the
             -- `COALESCE` above: a re-placement with a target chosen and
             -- nothing active yet still has no local copy anywhere. Pinned by
             -- the mid-re-placement phase of
             -- `a_stopped_evacuation_counts_as_unplaced_only_once_its_local_copy_is_gone`.
             COALESCE(
                 s.evacuation_restore_target = 'stopped' AND s.active_node_id IS NULL,
                 FALSE
             ) AS stopped_evacuation_unplaced
             FROM sandboxes s
             WHERE s.id = $1"
    ))
    .bind(sandbox_id)
    .fetch_optional(executor.into_sqlx())
    .await?;
    Ok(row.map(
        |(mapped_name, execution_name, placement_node_id, stopped_evacuation_unplaced)| {
            RestoreSourcePlanRow {
                mapped_name,
                execution_name,
                placement_node_id,
                stopped_evacuation_unplaced,
            }
        },
    ))
}

/// The Kubernetes node name registered for the node holding a row's local
/// disk, `active_node_id`, for a caller that may act on that disk only where
/// the placement record says it is. `None` when no row exists, the row holds
/// no node, that node registered no Kubernetes node name (`node_k8s`, written
/// at node registration), or a re-placement has chosen a different target.
///
/// Unlike [`restore_source_plan`], it never falls back to the newest execution
/// that named a node, and it reads `active_node_id` alone rather than
/// `COALESCE(target_node_id, active_node_id)`: a chosen target holds no local
/// copy until the re-placement lands, and an execution's node is history, not
/// where the disk is now.
pub async fn disk_pin_node_name(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<Option<String>, DbError> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT nk.k8s_node_name
           FROM sandboxes s
           JOIN node_k8s nk ON nk.node_id = s.active_node_id
          WHERE s.id = $1
            AND (s.target_node_id IS NULL OR s.target_node_id = s.active_node_id)"
    ))
    .bind(sandbox_id)
    .fetch_optional(executor.into_sqlx())
    .await?)
}

/// The disk artifact [`stopped_evacuation_restore_source`] selects: the
/// storage location's connection string, unvalidated, and the row's pinned
/// artifact id.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoppedEvacuationRestoreSourceRow {
    pub storage_connection_string: String,
    pub current_local_artifact_id: LocalArtifactId,
}

/// Select the disk artifact the evacuation restore sweep re-places an evacuated
/// `stopped` sandbox from, once the evacuation claim has moved the row to
/// `restoring`. `None` when nothing matches.
///
/// `evacuation_restore_target = 'stopped'` is what scopes this to the stopped
/// evacuation. A suspended evacuation's `restoring` row carries `'started'` or
/// `'paused'`, and a user restore clears the marker when it claims, so neither
/// can select a disk artifact here.
///
/// The pin ([`snapshot_is_current_local_artifact`]) is required: it is the only
/// thing that ties the URI to the bytes the drain published. The drain wrote it
/// (`record_stopped_evacuation_artifact`, which refuses to replace a pin with a
/// different id) before releasing the node, and the claim leaves it alone. The
/// id returned is the row's pin, not the snapshot's: the shared fragment makes
/// them equal, and the pin is the value sandbox-manager's own row carries.
///
/// Newest first, with an `sn.id` tiebreak: a retried backup of one artifact
/// mints a fresh `snapshots` row per attempt while keeping the same
/// `local_artifact_id`, so the pin can match several rows, and the latest
/// registered location is the one to load.
pub async fn stopped_evacuation_restore_source(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<Option<StoppedEvacuationRestoreSourceRow>, DbError> {
    let pinned = snapshot_is_current_local_artifact("s", "sn");
    let query = sql!(format!(
        "SELECT ssl.storage_connection_string, s.current_local_artifact_id
               FROM sandboxes s
               JOIN snapshots sn ON sn.sandbox_id = s.id
               JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = sn.id
              WHERE s.id = $1
                AND s.lifecycle = 'restoring'
                AND s.evacuation_restore_target = 'stopped'
                AND ssl.orphaned_at IS NULL
                AND sn.type = 'disk'
                AND sn.state = 'ready'
                AND {pinned}
              ORDER BY sn.timestamp DESC, sn.id DESC
              LIMIT 1"
    ));
    let row: Option<(String, LocalArtifactId)> = sqlx::query_as(sqlx::AssertSqlSafe(query))
        .bind(sandbox_id)
        .fetch_optional(executor.into_sqlx())
        .await?;
    Ok(
        row.map(|(storage_connection_string, current_local_artifact_id)| {
            StoppedEvacuationRestoreSourceRow {
                storage_connection_string,
                current_local_artifact_id,
            }
        }),
    )
}

/// Which full snapshot [`suspend_restore_storage_uri`] selects for a
/// `suspended` or `restoring` row. Each is its own statement.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SuspendRestoreSnapshot {
    /// A restore retry: the newest full snapshot in the restore's pre-claim
    /// source window, selected only when it is ready. A newer attempt in that
    /// window blocks older ready snapshots unless it is a failed retry of the
    /// same artifact ([`restore_retry_source_snapshot_is_current`]).
    RestoreRetrySource,
    /// The snapshot of the row's current local artifact
    /// ([`snapshot_is_current_local_artifact`]); a row without one restores
    /// only the newest full snapshot ([`no_newer_full_snapshot`]).
    NewestRemote,
    /// The snapshot of the row's current local artifact; a row without one
    /// restores a snapshot newer than its last placement
    /// ([`fresh_ready_snapshot_exists`]).
    PlacementFresh,
}

/// The statement [`suspend_restore_storage_uri`] runs for `snapshot`: `$1` =
/// the sandbox id. The newest candidate ([`suspend_restore_candidate`]) by
/// snapshot timestamp, and only that order.
fn suspend_restore_query(snapshot: SuspendRestoreSnapshot) -> String {
    let candidate = suspend_restore_candidate(snapshot, "s", "sn", "ssl");
    sql!(format!(
        "SELECT ssl.storage_connection_string
           FROM sandboxes s
           JOIN snapshots sn ON sn.sandbox_id = s.id
           JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = sn.id
          WHERE s.id = $1
            AND {candidate}
          ORDER BY sn.timestamp DESC
          LIMIT 1"
    ))
}

/// Boolean SQL fragment: the snapshot aliased `sn`, with its storage
/// location aliased `ssl`, is a candidate the `snapshot` selector loads for
/// the `sandboxes` row aliased `sandbox`, which picks the newest candidate
/// by `sn.timestamp`. The one definition of each selector's candidates:
/// [`suspend_restore_storage_uri`] runs it, and the v2 drain's evacuation
/// verdict asks it of the rows a node reports, so the two can't drift on
/// what a wake loads.
pub(crate) fn suspend_restore_candidate(
    snapshot: SuspendRestoreSnapshot,
    sandbox: &str,
    sn: &str,
    ssl: &str,
) -> String {
    let selector = match snapshot {
        SuspendRestoreSnapshot::RestoreRetrySource => {
            restore_retry_source_snapshot_is_current(sandbox, sn)
        }
        SuspendRestoreSnapshot::NewestRemote => {
            let marked = snapshot_is_current_local_artifact(sandbox, sn);
            let newest_full = no_newer_full_snapshot(sandbox, sn);
            format!(
                "({marked}
                  OR ({sandbox}.current_local_artifact_id IS NULL AND {newest_full}))"
            )
        }
        SuspendRestoreSnapshot::PlacementFresh => {
            let marked = snapshot_is_current_local_artifact(sandbox, sn);
            let fresh = fresh_ready_snapshot_exists(sandbox);
            format!(
                "({marked}
                  OR ({sandbox}.current_local_artifact_id IS NULL AND {fresh}))"
            )
        }
    };
    format!(
        "{sandbox}.lifecycle IN ('suspended', 'restoring')
            AND {ssl}.orphaned_at IS NULL
            AND {sn}.type = 'full'
            AND {sn}.state = 'ready'
            AND {selector}"
    )
}

/// The storage connection string of the newest ready full snapshot of a
/// `suspended` or `restoring` `sandbox_id` that has a live storage location
/// and matches `snapshot`, unvalidated. `None` when nothing matches.
///
/// The current-artifact branches use [`snapshot_is_current_local_artifact`],
/// the fragment the retention sweeper's never-prune-the-current-artifact
/// guard is built from, so the sweep cannot delete what those branches select.
pub async fn suspend_restore_storage_uri(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    snapshot: SuspendRestoreSnapshot,
) -> Result<Option<String>, DbError> {
    static RESTORE_RETRY_SOURCE: LazyLock<String> =
        LazyLock::new(|| suspend_restore_query(SuspendRestoreSnapshot::RestoreRetrySource));
    static NEWEST_REMOTE: LazyLock<String> =
        LazyLock::new(|| suspend_restore_query(SuspendRestoreSnapshot::NewestRemote));
    static PLACEMENT_FRESH: LazyLock<String> =
        LazyLock::new(|| suspend_restore_query(SuspendRestoreSnapshot::PlacementFresh));
    let query = match snapshot {
        SuspendRestoreSnapshot::RestoreRetrySource => &RESTORE_RETRY_SOURCE,
        SuspendRestoreSnapshot::NewestRemote => &NEWEST_REMOTE,
        SuspendRestoreSnapshot::PlacementFresh => &PLACEMENT_FRESH,
    };
    Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(query.as_str()))
        .bind(sandbox_id)
        .fetch_optional(executor.into_sqlx())
        .await?)
}

/// The storage connection string of the newest ready disk snapshot of a
/// `stopped` `sandbox_id` that has a live storage location and is the row's
/// current local artifact, unvalidated. `None` when nothing matches.
///
/// The pin ([`snapshot_is_current_local_artifact`]) is the only guard: it is
/// what ties the URI to these bytes, and the fragment the retention sweeper's
/// current-artifact guard is built from. Newest first, with an `sn.id`
/// tiebreak, because a retried backup of one artifact mints a fresh
/// `snapshots` row per attempt while keeping the same `local_artifact_id`.
pub async fn stopped_restore_storage_uri(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<Option<String>, DbError> {
    static QUERY: LazyLock<String> = LazyLock::new(|| {
        let pinned = snapshot_is_current_local_artifact("s", "sn");
        sql!(format!(
            "SELECT ssl.storage_connection_string
               FROM sandboxes s
               JOIN snapshots sn ON sn.sandbox_id = s.id
               JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = sn.id
              WHERE s.id = $1
                AND s.lifecycle = 'stopped'
                AND ssl.orphaned_at IS NULL
                AND sn.type = 'disk'
                AND sn.state = 'ready'
                AND {pinned}
              ORDER BY sn.timestamp DESC, sn.id DESC
              LIMIT 1"
        ))
    });
    Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(QUERY.as_str()))
        .bind(sandbox_id)
        .fetch_optional(executor.into_sqlx())
        .await?)
}
