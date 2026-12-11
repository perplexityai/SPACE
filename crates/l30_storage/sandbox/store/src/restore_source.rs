//! Reads that resolve what a sandbox restores from.
//!
//! [`select_restore_source`] is the one rule every substrate restores a
//! suspended sandbox's memory state by: the Kubernetes suspend selector, the
//! Direct substrate's remote candidate and the node-manager's
//! `GetSuspendSnapshotLocation` fallback all call it, and supply only where
//! the sandbox may be placed.
//!
//! The other reads resolve what the Kubernetes substrate restores a `stopped`
//! sandbox from: the unplaced restore plan of a `stopped` row and the disk
//! artifact a stopped evacuation is re-placed from, both by the node-drain
//! `evacuation_restore_target` marker, and the storage URI the stopped restore
//! selector loads.
//!
//! The Kubernetes store keeps the rest of restore source selection: which
//! rule a suspend restore asks for, the node-name fallback, the
//! missing-mapping warning and the validation of a selected storage URI. Every
//! read here is a plain read: it takes no lock, and runs on the executor the
//! caller passes.

use std::sync::LazyLock;

use pplx_space_accounts::NodeId;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_portability::{
    capture_rank, capture_rank_in_retry_window, capture_registered_at, fresh_ready_snapshot_exists,
    full_snapshot_outranked_by_generation, no_newer_full_snapshot, no_newer_suspend_capture,
    registered_before_restore_claim, restore_order_unordered,
    restore_order_unordered_in_retry_window, restore_pin_predates_claim,
    restore_retry_source_capture_is_current, restore_retry_source_snapshot_is_current,
    snapshot_is_current_local_artifact,
};
use pplx_space_snapshot_model::{ArtifactKind, ArtifactOrigin, LocalArtifactId, SnapshotId};
use pplx_space_sql_locator::sql;

#[cfg(test)]
mod tests;

/// How [`select_restore_source`] chooses: one of the four ways a caller
/// restores. A pinned row restores its pinned artifact under each, except as
/// [`Self::Retry`] says. An unpinned row restores only from suspend captures
/// under each: a named snapshot is taken while the sandbox runs, so one
/// registered after a suspend capture of the same execution is older state,
/// and a stop's backup holds no memory.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RestoreSourceMode {
    /// A user restore's first attempt on the sandbox's own node. An unpinned
    /// row takes its latest capture once that capture registered at or after
    /// the last placement and no full snapshot in any state outranks it by
    /// capture generation, so a `wake → modify → re-suspend` cycle can't
    /// restore the previous cycle's bytes while a later execution's upload is
    /// in flight or failed. A later capture of the same execution that is
    /// still uploading doesn't hold it.
    PlacementFresh,
    /// A restore away from the sandbox's node: a Direct restore on another
    /// node on its first attempt, and the node drain's evacuation restore on
    /// every attempt, a re-drive of a `restoring` row included, whether or
    /// not a target cohort places it. An unpinned row takes only the newest
    /// full snapshot, once it is ready ([`no_newer_suspend_capture`]), so a
    /// stale prior-cycle snapshot can't be read while the current suspend's
    /// upload is in flight or failed.
    NewestFull,
    /// A retry of a user or Direct restore the caller already claimed: the
    /// newest capture in the row's pre-claim source window
    /// ([`restore_retry_source_capture_is_current`]), or the pinned artifact
    /// when the window holds it. A failed restore branch can publish a later
    /// artifact, and the retry must load the state the restore started from.
    /// A Direct first attempt selects after its claim and isn't bound by it,
    /// so a capture first registered between the two is one that attempt can
    /// load and a retry passes over.
    Retry,
    /// A node-manager asking where to restore from, which it does on behalf
    /// of a restore the control plane already started: a claimed restore, or
    /// the recovery of a `started` sandbox whose runtime was lost. A
    /// `restoring` row selects as [`Self::Retry`] does. Only when that
    /// selects nothing does it accept any ready backup of the artifact of a
    /// source in the window, whenever it registered, before the placement or
    /// after the claim: the same bytes. A row in any other lifecycle selects
    /// as [`Self::PlacementFresh`] does without the placement comparison (the
    /// restore placed the sandbox before the node asks, so every capture
    /// predates that placement). The row needn't be `suspended` or `restoring`.
    NodeLookup,
}

impl RestoreSourceMode {
    /// [`Self::Retry`] for a caller retrying a claimed restore, else
    /// `first_attempt`.
    pub const fn or_retry(first_attempt: Self, retry: bool) -> Self {
        if retry { Self::Retry } else { first_attempt }
    }
}

/// Where the restoring caller requires the sandbox to be placed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RestoreSourcePlacement<'a> {
    /// Anywhere: the control plane is choosing.
    Any,
    /// Active on, or the target of a pending migration or restore to, one of
    /// these nodes: a node asking about its own sandboxes. A sandbox placed
    /// elsewhere selects nothing.
    PlacedOn(&'a [NodeId]),
}

/// The snapshot [`select_restore_source`] chose, and the storage location to
/// load it from. The connection string is unvalidated.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SelectedRestoreSource {
    pub snapshot_id: SnapshotId,
    pub storage_connection_string: String,
    pub size_bytes: Option<i64>,
}

/// What [`select_restore_source`] found.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RestoreSourceSelection {
    /// The capture to restore.
    Selected(SelectedRestoreSource),
    /// Nothing qualifies yet: no ready capture, the latest capture's upload
    /// is in flight or failed, or the row isn't restorable by the rule.
    Unavailable,
    /// The row would restore by capture order, and its history is unordered
    /// ([`restore_order_unordered`]): a suspend capture without a generation,
    /// in a history where another capture has one, that no later execution's
    /// capture orders. Either could be the latest, so the restore refuses rather than risk
    /// loading the older one. Terminal until an operator pins a capture
    /// (`restore_pin`), or a later execution's capture registers.
    Unordered,
}

/// The operator-facing reason for [`RestoreSourceSelection::Unordered`].
pub fn unordered_restore_source_message(sandbox_id: SandboxId) -> String {
    format!(
        "refusing to restore sandbox {sandbox_id}: its captures can't be ordered (a suspend capture \
         with no recorded capture generation that no later execution's capture orders), so the control \
         plane won't guess which is the latest; it restores once a capture is pinned"
    )
}

impl RestoreSourceSelection {
    /// The selected capture, if any.
    pub fn selected(self) -> Option<SelectedRestoreSource> {
        match self {
            Self::Selected(selected) => Some(selected),
            Self::Unavailable | Self::Unordered => None,
        }
    }
}

#[derive(sqlx::FromRow)]
struct SelectionRow {
    snapshot_id: Option<SnapshotId>,
    storage_connection_string: Option<String>,
    size_bytes: Option<i64>,
    pinned: Option<bool>,
    unordered: Option<bool>,
}

/// Select the capture a sandbox restores from, and its storage
/// location. The row must be `suspended` or `restoring`, except under
/// [`RestoreSourceMode::NodeLookup`].
pub async fn select_restore_source(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    mode: RestoreSourceMode,
    placement: RestoreSourcePlacement<'_>,
) -> Result<RestoreSourceSelection, DbError> {
    static PLACEMENT_FRESH: LazyLock<String> = LazyLock::new(|| {
        let pinned = snapshot_is_current_local_artifact("s", "sn");
        let rank = capture_rank("sn");
        let captured = capture_registered_at("sn");
        let outranked = full_snapshot_outranked_by_generation("s", "sn");
        let unordered = restore_order_unordered("s");
        sql!(format!(
            "WITH candidates AS (
                 SELECT sn.id AS snapshot_id,
                        ssl.storage_connection_string,
                        sn.size_bytes,
                        {rank} AS rank,
                        {captured} AS captured_at,
                        sn.local_artifact_id AS artifact_id,
                        {pinned} AS pinned,
                        sn.timestamp,
                        ssl.created_at AS location_created_at,
                        ssl.id AS location_id,
                        ({pinned}
                         OR ((s.placement_changed_at IS NULL
                              OR {captured} >= s.placement_changed_at)
                             AND NOT {outranked})) AS fresh
                   FROM sandboxes s
                   JOIN snapshots sn ON sn.sandbox_id = s.id
                   JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = sn.id
                  WHERE s.id = $1
                    AND ($2::uuid[] IS NULL
                         OR s.active_node_id = ANY($2)
                         OR s.target_node_id = ANY($2))
                    AND ssl.orphaned_at IS NULL
                    AND sn.type = 'full'
                    AND sn.state = 'ready'
                    AND s.lifecycle IN ('suspended', 'restoring')
                    AND ({pinned}
                         OR (s.current_local_artifact_id IS NULL
                             AND (sn.artifact_origin IS NULL OR sn.artifact_origin = 'suspend')))
             ),
             pick AS (
                 SELECT c.snapshot_id, c.storage_connection_string, c.size_bytes, c.pinned
                   FROM candidates c
                  WHERE (c.pinned
                         OR NOT EXISTS (
                             SELECT 1 FROM candidates later WHERE later.rank > c.rank
                         ))
                    AND c.fresh
                  ORDER BY c.pinned DESC, c.captured_at DESC, c.artifact_id DESC NULLS LAST,
                           c.timestamp DESC, c.snapshot_id DESC,
                           c.location_created_at DESC, c.location_id DESC
                  LIMIT 1
             )
             SELECT pick.snapshot_id, pick.storage_connection_string, pick.size_bytes,
                    pick.pinned,
                    (SELECT s.lifecycle IN ('suspended', 'restoring')
                            AND s.current_local_artifact_id IS NULL
                            AND {unordered}
                       FROM sandboxes s
                      WHERE s.id = $1
                        AND ($2::uuid[] IS NULL
                             OR s.active_node_id = ANY($2)
                             OR s.target_node_id = ANY($2))) AS unordered
               FROM (SELECT 1) AS one
               LEFT JOIN pick ON TRUE"
        ))
    });
    static NEWEST_FULL: LazyLock<String> = LazyLock::new(|| {
        let pinned = snapshot_is_current_local_artifact("s", "sn");
        let rank = capture_rank("sn");
        let captured = capture_registered_at("sn");
        let no_newer = no_newer_suspend_capture("s", "sn");
        let unordered = restore_order_unordered("s");
        sql!(format!(
            "WITH candidates AS (
                 SELECT sn.id AS snapshot_id,
                        ssl.storage_connection_string,
                        sn.size_bytes,
                        {rank} AS rank,
                        {captured} AS captured_at,
                        sn.local_artifact_id AS artifact_id,
                        {pinned} AS pinned,
                        sn.timestamp,
                        ssl.created_at AS location_created_at,
                        ssl.id AS location_id
                   FROM sandboxes s
                   JOIN snapshots sn ON sn.sandbox_id = s.id
                   JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = sn.id
                  WHERE s.id = $1
                    AND ($2::uuid[] IS NULL
                         OR s.active_node_id = ANY($2)
                         OR s.target_node_id = ANY($2))
                    AND ssl.orphaned_at IS NULL
                    AND sn.type = 'full'
                    AND sn.state = 'ready'
                    AND s.lifecycle IN ('suspended', 'restoring')
                    AND ({pinned}
                         OR (s.current_local_artifact_id IS NULL
                             AND (sn.artifact_origin IS NULL OR sn.artifact_origin = 'suspend')
                             AND {no_newer}))
             ),
             pick AS (
                 SELECT c.snapshot_id, c.storage_connection_string, c.size_bytes, c.pinned
                   FROM candidates c
                  WHERE c.pinned
                     OR NOT EXISTS (
                         SELECT 1 FROM candidates later WHERE later.rank > c.rank
                     )
                  ORDER BY c.pinned DESC, c.captured_at DESC, c.artifact_id DESC NULLS LAST,
                           c.timestamp DESC, c.snapshot_id DESC,
                           c.location_created_at DESC, c.location_id DESC
                  LIMIT 1
             )
             SELECT pick.snapshot_id, pick.storage_connection_string, pick.size_bytes,
                    pick.pinned,
                    (SELECT s.lifecycle IN ('suspended', 'restoring')
                            AND s.current_local_artifact_id IS NULL
                            AND {unordered}
                       FROM sandboxes s
                      WHERE s.id = $1
                        AND ($2::uuid[] IS NULL
                             OR s.active_node_id = ANY($2)
                             OR s.target_node_id = ANY($2))) AS unordered
               FROM (SELECT 1) AS one
               LEFT JOIN pick ON TRUE"
        ))
    });
    static RETRY: LazyLock<String> = LazyLock::new(|| {
        let pinned = snapshot_is_current_local_artifact("s", "sn");
        let rank = capture_rank_in_retry_window("s", "sn");
        let captured = capture_registered_at("sn");
        let window = registered_before_restore_claim("s", "sn");
        let pin_pre_claim = restore_pin_predates_claim("s");
        let retry = restore_retry_source_capture_is_current("s", "sn");
        let unordered_in_window = restore_order_unordered_in_retry_window("s");
        sql!(format!(
            "WITH candidates AS (
                 SELECT sn.id AS snapshot_id,
                        ssl.storage_connection_string,
                        sn.size_bytes,
                        {rank} AS rank,
                        {captured} AS captured_at,
                        sn.local_artifact_id AS artifact_id,
                        {pinned} AS pinned,
                        sn.timestamp,
                        ssl.created_at AS location_created_at,
                        ssl.id AS location_id
                   FROM sandboxes s
                   JOIN snapshots sn ON sn.sandbox_id = s.id
                   JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = sn.id
                  WHERE s.id = $1
                    AND ($2::uuid[] IS NULL
                         OR s.active_node_id = ANY($2)
                         OR s.target_node_id = ANY($2))
                    AND ssl.orphaned_at IS NULL
                    AND sn.type = 'full'
                    AND sn.state = 'ready'
                    AND s.lifecycle IN ('suspended', 'restoring')
                    AND CASE WHEN {pin_pre_claim} THEN ({pinned} AND {window})
                             ELSE ({retry} OR ({pinned} AND {window}))
                        END
             ),
             pick AS (
                 SELECT c.snapshot_id, c.storage_connection_string, c.size_bytes, c.pinned
                   FROM candidates c
                  WHERE c.pinned
                     OR NOT EXISTS (
                         SELECT 1 FROM candidates later WHERE later.rank > c.rank
                     )
                  ORDER BY c.pinned DESC, c.captured_at DESC, c.artifact_id DESC NULLS LAST,
                           c.timestamp DESC, c.snapshot_id DESC,
                           c.location_created_at DESC, c.location_id DESC
                  LIMIT 1
             )
             SELECT pick.snapshot_id, pick.storage_connection_string, pick.size_bytes,
                    pick.pinned,
                    (SELECT s.lifecycle IN ('suspended', 'restoring')
                            AND NOT {pin_pre_claim}
                            AND {unordered_in_window}
                       FROM sandboxes s
                      WHERE s.id = $1
                        AND ($2::uuid[] IS NULL
                             OR s.active_node_id = ANY($2)
                             OR s.target_node_id = ANY($2))) AS unordered
               FROM (SELECT 1) AS one
               LEFT JOIN pick ON TRUE"
        ))
    });
    static NODE_LOOKUP: LazyLock<String> = LazyLock::new(|| {
        let pinned = snapshot_is_current_local_artifact("s", "sn");
        let rank_window = capture_rank_in_retry_window("s", "sn");
        let rank_plain = capture_rank("sn");
        let captured = capture_registered_at("sn");
        let outranked = full_snapshot_outranked_by_generation("s", "sn");
        let window = registered_before_restore_claim("s", "sn");
        let pin_pre_claim = restore_pin_predates_claim("s");
        let retry = restore_retry_source_capture_is_current("s", "sn");
        let source_retry = restore_retry_source_capture_is_current("s", "source");
        let source_pinned = snapshot_is_current_local_artifact("s", "source");
        let source_window = registered_before_restore_claim("s", "source");
        let unordered = restore_order_unordered("s");
        let unordered_in_window = restore_order_unordered_in_retry_window("s");
        sql!(format!(
            "WITH candidates AS (
                 SELECT sn.id AS snapshot_id,
                        ssl.storage_connection_string,
                        sn.size_bytes,
                        CASE WHEN s.lifecycle = 'restoring' THEN {rank_window}
                             ELSE {rank_plain}
                        END AS rank,
                        {captured} AS captured_at,
                        sn.local_artifact_id AS artifact_id,
                        {pinned} AS pinned,
                        sn.timestamp,
                        ssl.created_at AS location_created_at,
                        ssl.id AS location_id,
                        (s.lifecycle = 'restoring' OR {pinned} OR NOT {outranked}) AS fresh,
                        (s.lifecycle <> 'restoring'
                         OR {pin_pre_claim}
                         OR {retry}
                         OR ({pinned} AND {window})) AS direct
                   FROM sandboxes s
                   JOIN snapshots sn ON sn.sandbox_id = s.id
                   JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = sn.id
                  WHERE s.id = $1
                    AND ($2::uuid[] IS NULL
                         OR s.active_node_id = ANY($2)
                         OR s.target_node_id = ANY($2))
                    AND ssl.orphaned_at IS NULL
                    AND sn.type = 'full'
                    AND sn.state = 'ready'
                    AND ((s.lifecycle = 'restoring'
                          AND {pin_pre_claim}
                          AND {pinned})
                         OR (s.lifecycle = 'restoring'
                             AND NOT {pin_pre_claim}
                             AND ({retry}
                                  OR ({pinned} AND {window})
                                  OR (sn.local_artifact_id IS NOT NULL
                                      AND EXISTS (
                                          SELECT 1
                                            FROM snapshots source
                                           WHERE source.sandbox_id = s.id
                                             AND source.type = 'full'
                                             AND source.local_artifact_id = sn.local_artifact_id
                                             AND source.artifact_kind = sn.artifact_kind
                                             AND ({source_retry}
                                                  OR ({source_pinned} AND {source_window}))
                                      ))))
                         OR (s.lifecycle <> 'restoring'
                             AND ({pinned}
                                  OR (s.current_local_artifact_id IS NULL
                                      AND (sn.artifact_origin IS NULL
                                           OR sn.artifact_origin = 'suspend')))))
             ),
             eligible AS (
                 SELECT c.*
                   FROM candidates c
                  WHERE c.direct
                     OR NOT EXISTS (SELECT 1 FROM candidates d WHERE d.direct)
             ),
             pick AS (
                 SELECT c.snapshot_id, c.storage_connection_string, c.size_bytes, c.pinned
                   FROM eligible c
                  WHERE (c.pinned
                         OR NOT EXISTS (
                             SELECT 1 FROM eligible later WHERE later.rank > c.rank
                         ))
                    AND c.fresh
                  ORDER BY c.pinned DESC, c.captured_at DESC, c.artifact_id DESC NULLS LAST,
                           c.timestamp DESC, c.snapshot_id DESC,
                           c.location_created_at DESC, c.location_id DESC
                  LIMIT 1
             )
             SELECT pick.snapshot_id, pick.storage_connection_string, pick.size_bytes,
                    pick.pinned,
                    (SELECT ((s.lifecycle = 'restoring'
                              AND NOT {pin_pre_claim}
                              AND {unordered_in_window})
                             OR (s.lifecycle <> 'restoring'
                                 AND s.current_local_artifact_id IS NULL
                                 AND {unordered}))
                       FROM sandboxes s
                      WHERE s.id = $1
                        AND ($2::uuid[] IS NULL
                             OR s.active_node_id = ANY($2)
                             OR s.target_node_id = ANY($2))) AS unordered
               FROM (SELECT 1) AS one
               LEFT JOIN pick ON TRUE"
        ))
    });
    let query = match mode {
        RestoreSourceMode::PlacementFresh => PLACEMENT_FRESH.as_str(),
        RestoreSourceMode::NewestFull => NEWEST_FULL.as_str(),
        RestoreSourceMode::Retry => RETRY.as_str(),
        RestoreSourceMode::NodeLookup => NODE_LOOKUP.as_str(),
    };
    let node_ids = match placement {
        RestoreSourcePlacement::Any => None,
        RestoreSourcePlacement::PlacedOn(node_ids) => Some(node_ids),
    };
    let row = sqlx::query_as::<_, SelectionRow>(sqlx::AssertSqlSafe(query))
        .bind(sandbox_id)
        .bind(node_ids)
        .fetch_one(executor.into_sqlx())
        .await?;
    let pick = match (row.snapshot_id, row.storage_connection_string) {
        (Some(snapshot_id), Some(storage_connection_string)) => Some(SelectedRestoreSource {
            snapshot_id,
            storage_connection_string,
            size_bytes: row.size_bytes,
        }),
        _ => None,
    };
    Ok(match pick {
        Some(pick) if row.pinned == Some(true) => RestoreSourceSelection::Selected(pick),
        _ if row.unordered == Some(true) => RestoreSourceSelection::Unordered,
        Some(pick) => RestoreSourceSelection::Selected(pick),
        None => RestoreSourceSelection::Unavailable,
    })
}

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

/// Which full snapshot [`suspend_restore_source`] and
/// [`suspend_restore_storage_uri`] select for a `suspended` or `restoring` row.
/// Each is its own statement.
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

/// The statement [`suspend_restore_source`] runs for `snapshot`: `$1` =
/// the sandbox id. The newest candidate ([`suspend_restore_candidate`]) by
/// snapshot timestamp, and only that order.
fn suspend_restore_query(snapshot: SuspendRestoreSnapshot) -> String {
    let candidate = suspend_restore_candidate(snapshot, "s", "sn", "ssl");
    sql!(format!(
        "SELECT ssl.storage_connection_string, sn.local_artifact_id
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
/// [`suspend_restore_source`] runs it, and the v2 drain's evacuation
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

/// The selected full snapshot's unvalidated storage connection string and
/// optional node-local artifact id (`snapshots.local_artifact_id`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SuspendRestoreSourceRow {
    pub storage_connection_string: String,
    pub local_artifact_id: Option<LocalArtifactId>,
}

/// Select the newest ready full snapshot of a `suspended` or `restoring`
/// `sandbox_id` that has a live storage location and matches `snapshot`,
/// returning its unvalidated storage connection string and optional
/// `local_artifact_id`. `None` when nothing matches.
///
/// The current-artifact branches use [`snapshot_is_current_local_artifact`],
/// the fragment the retention sweeper's never-prune-the-current-artifact
/// guard is built from, so the sweep cannot delete what those branches select.
pub async fn suspend_restore_source(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    snapshot: SuspendRestoreSnapshot,
) -> Result<Option<SuspendRestoreSourceRow>, DbError> {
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
    let row: Option<(String, Option<LocalArtifactId>)> =
        sqlx::query_as(sqlx::AssertSqlSafe(query.as_str()))
            .bind(sandbox_id)
            .fetch_optional(executor.into_sqlx())
            .await?;
    Ok(row.map(
        |(storage_connection_string, local_artifact_id)| SuspendRestoreSourceRow {
            storage_connection_string,
            local_artifact_id,
        },
    ))
}

/// The storage connection string of the newest ready full snapshot of a
/// `suspended` or `restoring` `sandbox_id` that has a live storage location
/// and matches `snapshot`, unvalidated. `None` when nothing matches.
pub async fn suspend_restore_storage_uri(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    snapshot: SuspendRestoreSnapshot,
) -> Result<Option<String>, DbError> {
    Ok(suspend_restore_source(executor, sandbox_id, snapshot)
        .await?
        .map(|row| row.storage_connection_string))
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

/// Select the newest ready `(disk, stop)` snapshot backing a `suspended` or
/// `restoring` sandbox's `(disk, stop)` artifact pin (excluding stopped
/// evacuation re-placements, which carry `evacuation_restore_target = 'stopped'`).
///
/// An offline memory drop (`crate::memory_drop`) pins the `suspended` row to its
/// newly copied `(disk, stop)` artifact while leaving the retained `full`
/// checkpoint in `snapshots`. Keying on [`snapshot_is_current_local_artifact`]
/// plus `sn.type = 'disk'` and `sn.artifact_origin = 'stop'` selects the disk
/// snapshot rather than the retained `full` checkpoint and shares its identity
/// guard with the retention sweeper.
pub async fn stop_disk_suspend_restore_source(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<Option<SuspendRestoreSourceRow>, DbError> {
    static QUERY: LazyLock<String> = LazyLock::new(|| {
        let pinned = snapshot_is_current_local_artifact("s", "sn");
        sql!(format!(
            "SELECT ssl.storage_connection_string, s.current_local_artifact_id
               FROM sandboxes s
               JOIN snapshots sn ON sn.sandbox_id = s.id
               JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = sn.id
              WHERE s.id = $1
                AND s.lifecycle IN ('suspended', 'restoring')
                AND s.evacuation_restore_target IS DISTINCT FROM 'stopped'
                AND s.current_local_artifact_kind = 'disk'
                AND s.current_local_artifact_origin = 'stop'
                AND ssl.orphaned_at IS NULL
                AND sn.type = 'disk'
                AND sn.artifact_origin = 'stop'
                AND sn.state = 'ready'
                AND {pinned}
              ORDER BY sn.timestamp DESC, sn.id DESC
              LIMIT 1"
        ))
    });
    let row: Option<(String, LocalArtifactId)> =
        sqlx::query_as(sqlx::AssertSqlSafe(QUERY.as_str()))
            .bind(sandbox_id)
            .fetch_optional(executor.into_sqlx())
            .await?;
    Ok(row.map(
        |(storage_connection_string, local_artifact_id)| SuspendRestoreSourceRow {
            storage_connection_string,
            local_artifact_id: Some(local_artifact_id),
        },
    ))
}

/// Current local artifact pin recorded on `sandboxes`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SandboxCurrentArtifactPin {
    pub local_artifact_id: LocalArtifactId,
    pub artifact_kind: ArtifactKind,
    pub artifact_origin: Option<ArtifactOrigin>,
}

impl SandboxCurrentArtifactPin {
    /// Whether the sandbox currently pins a `stop`-origin `disk` artifact (from
    /// an evacuated stop or an offline memory drop of a suspended sandbox).
    pub fn is_stop_disk(&self) -> bool {
        self.artifact_kind == ArtifactKind::Disk
            && self.artifact_origin == Some(ArtifactOrigin::Stop)
    }
}

/// Read `current_local_artifact_id`, `current_local_artifact_kind`, and
/// `current_local_artifact_origin` directly from `sandboxes` so Kubernetes
/// restore planning sees the live pin even when `:drop-memory` or a suspend
/// publication updated the row after `Sandbox` was loaded.
pub async fn current_local_artifact_pin(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<Option<SandboxCurrentArtifactPin>, DbError> {
    let row: Option<(LocalArtifactId, String, Option<String>)> = sqlx::query_as(sql!(
        "SELECT current_local_artifact_id,
                current_local_artifact_kind,
                current_local_artifact_origin
           FROM sandboxes
          WHERE id = $1
            AND current_local_artifact_id IS NOT NULL
            AND current_local_artifact_kind IS NOT NULL"
    ))
    .bind(sandbox_id)
    .fetch_optional(executor.into_sqlx())
    .await?;
    Ok(row.and_then(|(local_artifact_id, kind, origin)| {
        let artifact_kind = kind.parse().ok()?;
        let artifact_origin = match origin {
            Some(raw) => Some(raw.parse().ok()?),
            None => None,
        };
        Some(SandboxCurrentArtifactPin {
            local_artifact_id,
            artifact_kind,
            artifact_origin,
        })
    }))
}
