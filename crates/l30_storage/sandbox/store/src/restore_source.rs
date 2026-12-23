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
use pplx_space_artifact_model::StorageUri;
use pplx_space_node_model::SubstrateKind;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_portability::{
    capture_rank, capture_rank_in_retry_window, capture_registered_at, fresh_ready_snapshot_exists,
    fresh_restore_claim_blocked_by_clock, full_snapshot_outranked_by_generation,
    no_newer_full_snapshot, registered_before_restore_claim, restore_order_unordered,
    restore_order_unordered_in_retry_window, restore_pin_predates_claim,
    restore_retry_source_capture_is_current, restore_retry_source_snapshot_is_current,
    restore_retry_source_snapshot_window, retry_restore_history,
    snapshot_is_current_local_artifact, suspend_restore_history,
};
use pplx_space_snapshot_model::{LocalArtifactId, SnapshotId};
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
    /// full snapshot, once it is ready ([`pplx_space_sandbox_portability::no_newer_suspend_capture`]), so a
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

// The three ranked modes share one selection. Generate only the requested
// mode: even unused branches of a parameterized CASE cost a plan per call.
// The caller supplies s (id, lifecycle, lifecycle_changed_at, placement_changed_at
// and current_local_artifact_id/kind). Rank before testing freshness so a stale
// winner can't expose an older capture. OFFSET 0 keeps PostgreSQL from inlining
// the unordered check at each reference in the pick and its caller.
fn source_joins(selector: SuspendRestoreSnapshot) -> String {
    let pinned = snapshot_is_current_local_artifact("s", "sn");
    let (order, unpinned, eligible, fresh) = match selector {
        SuspendRestoreSnapshot::RestoreRetrySource => {
            let pin_pre_claim = restore_pin_predates_claim("s");
            let window = registered_before_restore_claim("s", "sn");
            (
                retry_restore_history("s"),
                format!("NOT {pin_pre_claim}"),
                format!("({pinned} AND {window}) OR (NOT {pin_pre_claim} AND sn.newest_suspend)"),
                "TRUE".to_owned(),
            )
        }
        SuspendRestoreSnapshot::PlacementFresh | SuspendRestoreSnapshot::NewestRemote => {
            let (suspend, fresh) = if selector == SuspendRestoreSnapshot::PlacementFresh {
                (
                    "(sn.artifact_origin IS NULL OR sn.artifact_origin = 'suspend')",
                    format!(
                        "{pinned} OR ((s.placement_changed_at IS NULL
                             OR sn.registered_at >= s.placement_changed_at) AND NOT sn.outranked)"
                    ),
                )
            } else {
                ("sn.newest_suspend", "TRUE".to_owned())
            };
            (
                suspend_restore_history("s"),
                "s.current_local_artifact_id IS NULL".to_owned(),
                format!("{pinned} OR (s.current_local_artifact_id IS NULL AND {suspend})"),
                fresh,
            )
        }
    };
    // Materialize all full backups once per projection. Even a failed
    // attempt can establish the first registration. Only ready, live
    // candidates compete for the pick or witness a tie. An unfinished
    // upload compares both unrestricted ranks: a post-claim attempt can
    // establish the pin's generation without changing the retry winner.
    format!(
        "LEFT JOIN LATERAL (
             WITH history AS MATERIALIZED ({order}),
             candidates AS (
                 SELECT sn.id AS snapshot_id, ssl.storage_connection_string,
                        sn.rank, sn.full_rank, MAX(sn.rank) OVER () AS top_rank,
                        sn.registered_at AS captured_at, sn.local_artifact_id AS artifact_id,
                        sn.artifact_kind, {pinned} AS pinned,
                        sn.timestamp, ssl.created_at AS location_created_at, ssl.id AS location_id,
                        ({fresh}) AS fresh
                   FROM history sn
                   JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = sn.id
                  WHERE ssl.orphaned_at IS NULL
                    AND sn.state = 'ready'
                    AND ({eligible})
             )
             SELECT c.snapshot_id, c.storage_connection_string, c.pinned, flags.unordered,
                    c.artifact_id, c.artifact_kind,
                    EXISTS (
                        SELECT 1 FROM candidates peer
                         WHERE peer.rank IS NOT DISTINCT FROM c.rank
                           AND peer.captured_at = c.captured_at
                           AND peer.snapshot_id <> c.snapshot_id
                           AND (c.artifact_id IS NULL OR (peer.artifact_id, peer.artifact_kind)
                                IS DISTINCT FROM (c.artifact_id, c.artifact_kind))
                    ) AS tied,
                    c.snapshot_id IS NOT NULL AND EXISTS (
                        SELECT 1 FROM history inflight
                         WHERE inflight.state = 'creating'
                           AND COALESCE(inflight.artifact_origin, 'suspend') = 'suspend'
                           AND (c.artifact_id IS NULL
                                OR inflight.local_artifact_id IS DISTINCT FROM c.artifact_id)
                           AND CASE WHEN inflight.full_rank <> c.full_rank THEN inflight.full_rank > c.full_rank
                                    ELSE inflight.registered_at >= c.captured_at END
                    ) AS newer_upload
               FROM (
                   SELECT {unpinned} AND EXISTS (SELECT 1 FROM history WHERE unordered) AS unordered
                    WHERE s.lifecycle IN ('suspended', 'restoring')
                   OFFSET 0
               ) flags
               LEFT JOIN LATERAL (
                   SELECT snapshot_id, storage_connection_string, pinned, artifact_id, artifact_kind,
                          rank, full_rank, captured_at
                     FROM candidates
                    WHERE (pinned OR rank IS NULL OR rank = top_rank)
                      AND fresh
                      AND (pinned OR NOT flags.unordered)
                    ORDER BY pinned DESC, captured_at DESC, artifact_id DESC NULLS LAST,
                             timestamp DESC, snapshot_id DESC, location_created_at DESC, location_id DESC
                    LIMIT 1
               ) c ON TRUE
         ) pick ON TRUE"
    )
}

/// The same selection for a row projected by the caller, including a
/// hypothetical claim or a row with its placement cleared. Disposal checks
/// a tie, a newer upload and legacy-reader agreement without changing the
/// pick. Never look past a refused winner to another location or capture.
pub(crate) fn restore_selection_join(
    name: &str,
    sandbox: &str,
    selector: SuspendRestoreSnapshot,
) -> String {
    let joins = source_joins(selector);
    let legacy = legacy_candidates(selector);
    // The timestamp reader has no tie-breaker. Every possible first row
    // must agree on the bytes and the validated location. Without artifact
    // identity only the very same snapshot proves agreement. Remove this
    // veto only once all deployed and rollback readers include #3140.
    format!(
        "LEFT JOIN LATERAL (
             SELECT pick.snapshot_id, pick.artifact_id AS local_artifact_id, pick.artifact_kind,
                    pick.tied, pick.storage_connection_string AS uri, pick.unordered,
                    COALESCE(pick.newer_upload, FALSE) AS newer_upload,
                    pick.snapshot_id IS NOT NULL AND NOT COALESCE((
                        SELECT bool_and(
                            (old.id = pick.snapshot_id OR
                             (pick.artifact_id IS NOT NULL
                              AND old.local_artifact_id IS NOT DISTINCT FROM pick.artifact_id
                              AND old.artifact_kind IS NOT DISTINCT FROM pick.artifact_kind))
                            AND old.storage_connection_string = pick.storage_connection_string)
                          FROM ({legacy}) old
                    ), FALSE) AS legacy_disagrees
               FROM LATERAL (
                   SELECT {sandbox}.id, {sandbox}.lifecycle, {sandbox}.lifecycle_changed_at,
                          {sandbox}.placement_changed_at, {sandbox}.current_local_artifact_id,
                          {sandbox}.current_local_artifact_kind
               ) s
               {joins}
         ) {name} ON TRUE"
    )
}

/// A new user wake needs a placement-fresh source (NewestFull for Direct
/// remote restore) and a retry after claim. Only Kubernetes used the
/// pre-cutover timestamp reader; Direct already selected by capture order.
/// An existing claim keeps its cutoff, even when a later branch has published
/// a different pin. An evacuation uses NewestFull on every attempt. Until
/// claimed, the marker also permits a user takeover, which clears it.
/// Once claimed, keep checking the pre-claim source, not just a later
/// publication that the evacuation could now load. Activation can preserve
/// a full pin on a started or paused row. For a former host, model recovery
/// to suspended: pod and orphan recovery clear placement, which can postdate
/// the pin. Keep the retry check: a legacy retry could pick another backup
/// even when the first wake would use the pin.
pub(super) async fn durable_restore_source(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<bool, DbError> {
    Ok(durable_restore_capture(executor, sandbox_id)
        .await?
        .is_some())
}

/// A capture every applicable restore path agrees on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct DurableCapture {
    /// The backup one of those paths loads. Another may load a different
    /// backup attempt of the same `artifact_id`.
    pub(super) snapshot_id: SnapshotId,
    /// `None` for a backup recorded without an artifact identity.
    pub(super) artifact_id: Option<LocalArtifactId>,
}

/// The capture behind [`durable_restore_source`]'s answer, or `None` when
/// that is `false`.
pub(super) async fn durable_restore_capture(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<Option<DurableCapture>, DbError> {
    #[derive(sqlx::FromRow)]
    struct Source {
        snapshot_id: Option<SnapshotId>,
        artifact_id: Option<LocalArtifactId>,
        uri: Option<String>,
    }
    let rows: Vec<Source> = sqlx::query_as(sqlx::AssertSqlSafe(durable_query()))
        .bind(sandbox_id)
        .bind(SubstrateKind::Space)
        .fetch_all(executor.into_sqlx())
        .await?;
    let Some(first) = rows.first() else {
        return Ok(None);
    };
    // Eviction asks about the sandbox, not a reported artifact. Retries may
    // read another backup attempt of the same immutable bytes. Without an
    // identity only the very same snapshot proves agreement; unlike drain
    // we don't have to match a reported id.
    let agreed = rows.iter().all(|row| {
        row.uri
            .as_deref()
            .is_some_and(|uri| StorageUri::parse(uri).is_ok())
            && match first.artifact_id {
                Some(id) => row.artifact_id == Some(id),
                None => row.snapshot_id == first.snapshot_id,
            }
    });
    Ok(first
        .snapshot_id
        .filter(|_| agreed)
        .map(|snapshot_id| DurableCapture {
            snapshot_id,
            artifact_id: first.artifact_id,
        }))
}

pub(super) fn durable_query() -> &'static str {
    static QUERY: LazyLock<String> = LazyLock::new(|| {
        let read = |selector| {
            let join = restore_selection_join("pick", "target", selector);
            format!("SELECT target.direct, pick.* FROM target {join}")
        };
        let fresh = read(SuspendRestoreSnapshot::PlacementFresh);
        let newest = read(SuspendRestoreSnapshot::NewestRemote);
        let retry = read(SuspendRestoreSnapshot::RestoreRetrySource);
        // Model recovery first so admission and selection see the same
        // placement and cutoff. Only a fresh claim needs clock admission.
        let blocked =
            fresh_restore_claim_blocked_by_clock("modeled", "modeled.lifecycle_changed_at");
        sql!(format!(
            "WITH modeled AS (
                   SELECT id, CASE WHEN lifecycle IN ('started', 'paused') THEN 'suspended' ELSE lifecycle END AS lifecycle,
                          CASE WHEN lifecycle IN ('started', 'paused') THEN NULL
                               ELSE placement_changed_at END AS placement_changed_at,
                          managed_by = $2 AS direct, current_local_artifact_id,
                          current_local_artifact_kind, evacuation_restore_target,
                          CASE WHEN lifecycle = 'restoring' THEN lifecycle_changed_at
                               ELSE statement_timestamp() END AS lifecycle_changed_at
                     FROM sandboxes WHERE id = $1 AND (
                         lifecycle IN ('suspended', 'restoring')
                         OR (lifecycle IN ('started', 'paused') AND current_local_artifact_id IS NOT NULL
                             AND current_local_artifact_kind = 'full'))
             ), target AS MATERIALIZED (
                   SELECT modeled.* FROM modeled
                    WHERE modeled.lifecycle = 'restoring' OR NOT {blocked}
             ), sources AS (
                   {fresh} WHERE NOT target.direct AND target.lifecycle = 'suspended'
                   UNION ALL
                   {newest} WHERE target.evacuation_restore_target IS NOT NULL
                               OR (target.direct AND target.lifecycle = 'suspended')
                   UNION ALL
                   {retry}
             )
             SELECT snapshot_id, local_artifact_id AS artifact_id,
                    CASE WHEN NOT newer_upload AND NOT tied AND (direct OR NOT legacy_disagrees)
                              AND (artifact_kind = 'full'
                                   OR (local_artifact_id IS NULL AND artifact_kind IS NULL))
                         THEN uri END AS uri
               FROM sources"
        ))
    });
    &QUERY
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
    let node_ids = match placement {
        RestoreSourcePlacement::Any => None,
        RestoreSourcePlacement::PlacedOn(node_ids) => Some(node_ids),
    };
    Ok(
        sqlx::query_as::<_, SelectionRow>(sqlx::AssertSqlSafe(selection_query(mode)))
            .bind(sandbox_id)
            .bind(node_ids)
            .fetch_optional(executor.into_sqlx())
            .await?
            .map_or(RestoreSourceSelection::Unavailable, SelectionRow::selection),
    )
}

pub(super) fn selection_query(mode: RestoreSourceMode) -> &'static str {
    fn ranked(selector: SuspendRestoreSnapshot) -> String {
        let joins = source_joins(selector);
        sql!(format!(
            "SELECT pick.snapshot_id, pick.storage_connection_string, selected.size_bytes,
                    pick.pinned, pick.unordered
               FROM sandboxes s
               {joins}
               LEFT JOIN snapshots selected ON selected.id = pick.snapshot_id
              WHERE s.id = $1
                AND ($2::uuid[] IS NULL
                     OR s.active_node_id = ANY($2)
                     OR s.target_node_id = ANY($2))"
        ))
    }
    static FRESH: LazyLock<String> =
        LazyLock::new(|| ranked(SuspendRestoreSnapshot::PlacementFresh));
    static NEWEST: LazyLock<String> =
        LazyLock::new(|| ranked(SuspendRestoreSnapshot::NewestRemote));
    static RETRY: LazyLock<String> =
        LazyLock::new(|| ranked(SuspendRestoreSnapshot::RestoreRetrySource));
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
    match mode {
        RestoreSourceMode::NodeLookup => &NODE_LOOKUP,
        RestoreSourceMode::PlacementFresh => &FRESH,
        RestoreSourceMode::NewestFull => &NEWEST,
        RestoreSourceMode::Retry => &RETRY,
    }
}

impl SelectionRow {
    fn selection(self) -> RestoreSourceSelection {
        let pick = match (self.snapshot_id, self.storage_connection_string) {
            (Some(snapshot_id), Some(storage_connection_string)) => Some(SelectedRestoreSource {
                snapshot_id,
                storage_connection_string,
                size_bytes: self.size_bytes,
            }),
            _ => None,
        };
        match pick {
            Some(pick) if self.pinned == Some(true) => RestoreSourceSelection::Selected(pick),
            _ if self.unordered == Some(true) => RestoreSourceSelection::Unordered,
            Some(pick) => RestoreSourceSelection::Selected(pick),
            None => RestoreSourceSelection::Unavailable,
        }
    }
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

/// Pre-#3140 timestamp reader. A compatibility veto, never a source of
/// authority for a current restore.
fn legacy_candidates(snapshot: SuspendRestoreSnapshot) -> String {
    // A later ready row in the window always blocks an earlier one: the
    // retry exception is only for failed attempts. Check for disqualifying
    // attempts against all states, but only for the latest ready ties.
    let (selector, current) = match snapshot {
        SuspendRestoreSnapshot::RestoreRetrySource => (
            restore_retry_source_snapshot_window("s", "sn"),
            restore_retry_source_snapshot_is_current("s", "sn"),
        ),
        SuspendRestoreSnapshot::NewestRemote => {
            let marked = snapshot_is_current_local_artifact("s", "sn");
            let newest_full = no_newer_full_snapshot("s", "sn");
            (
                format!("({marked} OR s.current_local_artifact_id IS NULL)"),
                format!("(s.current_local_artifact_id IS NOT NULL OR {newest_full})"),
            )
        }
        SuspendRestoreSnapshot::PlacementFresh => {
            let marked = snapshot_is_current_local_artifact("s", "sn");
            let fresh = fresh_ready_snapshot_exists("s");
            (
                format!("({marked} OR (s.current_local_artifact_id IS NULL AND {fresh}))"),
                "TRUE".to_owned(),
            )
        }
    };
    format!(
        "SELECT sn.id, sn.local_artifact_id, sn.artifact_kind, sn.storage_connection_string
           FROM (
               SELECT sn.id, sn.local_artifact_id, sn.artifact_kind, sn.artifact_origin,
                      sn.timestamp, ssl.storage_connection_string
                 FROM snapshots sn
                 JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = sn.id
                WHERE sn.sandbox_id = s.id
                  AND s.lifecycle IN ('suspended', 'restoring')
                  AND ssl.orphaned_at IS NULL
                  AND sn.type = 'full'
                  AND sn.state = 'ready'
                  AND {selector}
                ORDER BY sn.timestamp DESC FETCH FIRST 1 ROW WITH TIES
           ) sn
          WHERE {current}"
    )
}

fn suspend_restore_query(snapshot: SuspendRestoreSnapshot) -> String {
    let candidates = legacy_candidates(snapshot);
    sql!(format!(
        "SELECT chosen.storage_connection_string
           FROM sandboxes s
           CROSS JOIN LATERAL ({candidates}) chosen
          WHERE s.id = $1 LIMIT 1"
    ))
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
