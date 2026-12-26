//! Whether a sandbox still needs the node a v2 drain is draining, for an
//! evacuation the node reported: the one answer the controller records an
//! evacuation by, which lets `draining` become `drained` and `terminating`
//! fence.
//!
//! `decide` is a pure function over the facts `read_facts` reads of each
//! reported sandbox's row, in one statement for the whole report. It is
//! default-deny: a row is released only for a reason [`ReleaseReason`]
//! names, and every other row holds the node, a row in a lifecycle this
//! build doesn't know among them.
//!
//! For a suspended row, require the catalog selection a user wake would
//! make both on its first attempt and on retry after claiming the row.
//! [`crate::restore_source::select_restore_source`] and this read share the
//! same capture order, pin, retry window and unordered refusal. A legacy
//! reader that could miss the selected source also holds disposal. A pod with
//! an existing restore storage URI annotation can reuse it instead.
//! [`ReleaseReason::Durable`] requires the reported full artifact itself.
//! The separate [`ReleaseReason::ReportedCopyDurable`] exception requires
//! both copies, a concrete other home, no active execution, and a selected
//! source that doesn't depend on a pin overriding another capture. These
//! reads take no retention fence. Any other row is released only
//! when it is gone or terminal, or when an active execution of it is bound
//! to another node by name; a placement elsewhere alone doesn't prove the
//! sandbox has left the node.
//!
//! A row with a bound volume whose bytes the node holds is released only
//! when it is gone or terminal, before any of the above is asked: a drain
//! doesn't move it.

use std::sync::LazyLock;

use pplx_space_accounts::NodeId;
use pplx_space_artifact_model::StorageUri;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle, SandboxLifecycleParseError};
use pplx_space_sandbox_portability::{
    bound_volume_on_node_exists, capture_registered_at, fresh_restore_claim_blocked_by_clock,
    pinned_capture_is_restore_source,
};
use pplx_space_sql_locator::sql;
use uuid::Uuid;

use crate::StoredSandboxLifecycle;
use crate::restore_source::{SuspendRestoreSnapshot, restore_selection_join};

/// One evacuation a sealed node's `DrainNode` answer lists: the sandbox and
/// the full local artifact the node names for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ReportedEvacuation {
    pub sandbox_id: SandboxId,
    pub artifact_id: Uuid,
}

/// What the verdict answers for one reported evacuation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EvacuationVerdict {
    /// The sandbox no longer needs the node, for this reason.
    Released(ReleaseReason),
    /// The sandbox may still need the node; the text says why, naming the
    /// reported artifact, for the operator.
    Holds(String),
}

/// Why a sandbox no longer needs the draining node.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReleaseReason {
    /// The row is gone.
    Gone,
    /// The row is `failed`, or the `deleted` tombstone.
    Terminal,
    /// The row has an active execution bound to another node by name, and
    /// isn't active on this one.
    RunsElsewhere,
    /// The row is `suspended` and a user wake would restore exactly the
    /// reported artifact from the catalog.
    Durable,
    /// The row is `suspended`, a user wake would restore another full
    /// capture, the same one by both selectors, and the catalog holds the
    /// reported artifact durable too: the row is homed on a concrete other
    /// node, under another Kubernetes name, neither pointer names this node,
    /// and it has no active execution anywhere.
    ReportedCopyDurable,
}

/// The canonical selection's artifact identity, not its backup attempt id.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct WakePick {
    /// The picked snapshot's local artifact, and its kind.
    pub(super) artifact_id: Option<Uuid>,
    pub(super) artifact_kind: Option<String>,
    /// Its storage connection string, unvalidated.
    pub(super) storage_uri: String,
    /// Another artifact shares the same capture rank and registration.
    pub(super) tied: bool,
}

impl WakePick {
    /// The pick is exactly the reported full artifact, unambiguous, at a
    /// location that parses as a storage URI, as the wake requires before
    /// it hands the location to a node.
    pub(super) fn restores(&self, reported: Uuid) -> bool {
        !self.tied
            && self.artifact_id == Some(reported)
            && self.artifact_kind.as_deref() == Some("full")
            && StorageUri::parse(&self.storage_uri).is_ok()
    }
}

/// The facts of one row [`decide`] answers from, as [`read_facts`] reads
/// them.
#[derive(Clone, Debug, PartialEq, Eq)]
struct EvacuationFacts {
    /// The stored lifecycle, or why it doesn't parse.
    lifecycle: Result<StoredSandboxLifecycle, SandboxLifecycleParseError>,
    active_node_id: Option<NodeId>,
    target_node_id: Option<NodeId>,
    /// An active execution of the row is bound to a node by name, and that
    /// name isn't the draining node's. An execution no node is bound to yet
    /// doesn't count, and neither does any execution while the draining
    /// node has no recorded name.
    runs_on_named_other_node: bool,
    /// A pin isn't the only reason a different capture wins over the report.
    pin_agrees_with_history: bool,
    claim_clock_blocked: bool,
    unordered: bool,
    newer_upload: bool,
    legacy_disagrees: bool,
    /// The reported capture first registered at or after placement, or
    /// the row has no placement clock.
    reported_after_placement: bool,
    /// What the placement-fresh selector would load for the row as it is.
    fresh_pick: Option<WakePick>,
    /// What the restore-retry selector would load once a user wake claims
    /// the row: `restoring`, its `lifecycle_changed_at` now, its placement
    /// clock left as it is.
    retry_pick: Option<WakePick>,
    /// The live storage locations of the row's ready full snapshots of the
    /// reported artifact, unvalidated, whenever they were taken.
    reported_uris: Vec<String>,
    /// The Kubernetes name mapped to the row's home, its target node or else
    /// its active node; none when it has no home or the home no mapping.
    home_k8s_name: Option<String>,
    /// The draining node's Kubernetes name, if it has one.
    node_k8s_name: Option<String>,
    /// The row has an active execution, on any node or on none.
    has_active_execution: bool,
    /// The draining node holds the bytes of a volume bound to the row.
    volume_on_node: bool,
}

impl EvacuationFacts {
    /// A user wake would restore exactly `reported`, whichever selector its
    /// path asks: both pick it, unambiguously, at a location a wake accepts.
    fn wake_restores(&self, reported: Uuid) -> bool {
        [&self.fresh_pick, &self.retry_pick]
            .iter()
            .all(|pick| pick.as_ref().is_some_and(|pick| pick.restores(reported)))
    }
}

/// Why a `stopped` row holds the node.
pub const STOPPED_HELD: &str = "a stopped sandbox: drain v2 doesn't move stopped sandboxes";

/// Why a row with a bound volume on the node holds it.
pub const VOLUME_BOUND_HELD: &str = "a sandbox with a bound volume: a drain doesn't move it";

/// Whether the sandbox whose facts are `facts` (`None`: the row is gone)
/// still needs `node_id`, for the evacuation of the full artifact
/// `reported` the node reported.
///
/// Released, and nothing else:
/// - the row is gone, `failed`, or the `deleted` tombstone;
/// - `suspended`, and a user wake would restore exactly `reported`;
/// - `suspended`, a user wake would restore another full capture, and
///   [`listed_copy_hold`] finds nothing that keeps `reported` from being
///   durable while the row lives on a concrete other node;
/// - `started`, `paused` or `suspending`, not active on the node, with an
///   active execution bound to a named other node;
/// - in any other lifecycle this build knows, homed on another node, not
///   active on this one, with an active execution bound to a named other
///   node.
///
/// A row that is neither `failed` nor the `deleted` tombstone, with a bound
/// volume whose bytes the node holds, is released for none of these reasons:
/// it holds the node for [`VOLUME_BOUND_HELD`].
///
/// Every other row holds the node, with a reason that names `reported`.
fn decide(node_id: NodeId, reported: Uuid, facts: Option<&EvacuationFacts>) -> EvacuationVerdict {
    use EvacuationVerdict::{Holds, Released};
    let Some(facts) = facts else {
        return Released(ReleaseReason::Gone);
    };
    let lifecycle = match &facts.lifecycle {
        Ok(StoredSandboxLifecycle::Deleted) => return Released(ReleaseReason::Terminal),
        Ok(StoredSandboxLifecycle::Live(lifecycle)) => *lifecycle,
        Err(error) => {
            return Holds(format!(
                "the row's lifecycle {:?} is unknown to this controller (reported artifact \
                 {reported})",
                error.value
            ));
        }
    };
    if lifecycle != SandboxLifecycle::Failed && facts.volume_on_node {
        return Holds(format!(
            "{VOLUME_BOUND_HELD} (reported artifact {reported})"
        ));
    }
    let active_here = facts.active_node_id == Some(node_id);
    let home = facts.target_node_id.or(facts.active_node_id);
    let homed_elsewhere = home.is_some_and(|home| home != node_id);
    let runs_elsewhere = !active_here && facts.runs_on_named_other_node;
    match lifecycle {
        SandboxLifecycle::Failed => Released(ReleaseReason::Terminal),
        SandboxLifecycle::Suspended => suspended(node_id, reported, facts),
        SandboxLifecycle::Started | SandboxLifecycle::Paused | SandboxLifecycle::Suspending => {
            if active_here {
                Holds(format!(
                    "the node's suspend isn't projected onto the row yet (reported artifact \
                     {reported})"
                ))
            } else if runs_elsewhere {
                // Running again, on an execution elsewhere: a user's call
                // moved it.
                Released(ReleaseReason::RunsElsewhere)
            } else {
                Holds(format!(
                    "the row runs nowhere the control plane knows of yet (reported artifact \
                     {reported})"
                ))
            }
        }
        SandboxLifecycle::Stopped => {
            if homed_elsewhere && runs_elsewhere {
                Released(ReleaseReason::RunsElsewhere)
            } else {
                Holds(format!("{STOPPED_HELD} (reported artifact {reported})"))
            }
        }
        SandboxLifecycle::Created
        | SandboxLifecycle::Creating
        | SandboxLifecycle::Starting
        | SandboxLifecycle::Restoring
        | SandboxLifecycle::Pausing
        | SandboxLifecycle::Resuming
        | SandboxLifecycle::Stopping
        | SandboxLifecycle::Deleting
        | SandboxLifecycle::Checkpointing
        | SandboxLifecycle::Quarantined => {
            if homed_elsewhere && runs_elsewhere {
                Released(ReleaseReason::RunsElsewhere)
            } else {
                Holds(format!(
                    "the row is {lifecycle} with no active execution bound to another node: it \
                     may still need the node (reported artifact {reported})"
                ))
            }
        }
    }
}

/// [`decide`]'s `suspended` branch: released when a user wake would restore
/// exactly `reported`, or another full capture with `reported` durable too
/// ([`listed_copy_hold`]); otherwise the first thing that keeps it from doing
/// so.
fn suspended(node_id: NodeId, reported: Uuid, facts: &EvacuationFacts) -> EvacuationVerdict {
    use EvacuationVerdict::{Holds, Released};
    if facts.claim_clock_blocked {
        return Holds(format!(
            "a fresh restore claim must wait for the database clock (reported artifact {reported})"
        ));
    }
    if facts.unordered {
        return Holds(format!(
            "a wake refuses unordered captures (reported artifact {reported})"
        ));
    }
    if facts.newer_upload {
        return Holds(format!(
            "a newer suspend upload may still need this node (reported artifact {reported})"
        ));
    }
    let release = |reason| {
        if facts.legacy_disagrees {
            Holds(format!(
                "the legacy restore reader does not agree on the source (reported artifact {reported})"
            ))
        } else {
            Released(reason)
        }
    };
    if facts.wake_restores(reported) {
        return release(ReleaseReason::Durable);
    }
    let picks = [&facts.fresh_pick, &facts.retry_pick];
    let tied = picks
        .iter()
        .any(|pick| pick.as_ref().is_some_and(|pick| pick.tied));
    let other = picks.iter().filter_map(|pick| pick.as_ref()).find(|pick| {
        pick.artifact_id != Some(reported) || pick.artifact_kind.as_deref() != Some("full")
    });
    if !tied && let Some(other) = other {
        let held = match other.artifact_id {
            Some(artifact) => format!(
                "a wake would restore artifact {artifact}, not the reported artifact {reported}"
            ),
            None => format!(
                "a wake would restore a snapshot with no artifact identity, not the reported \
                 artifact {reported}"
            ),
        };
        return match listed_copy_hold(node_id, reported, facts) {
            None => release(ReleaseReason::ReportedCopyDurable),
            Some(why) => Holds(format!("{held}, and {why}")),
        };
    }
    Holds(if tied {
        format!(
            "different captures of the same rank registered at the same time; a wake's \
             tiebreaker cannot prove the reported artifact {reported} safe to discard"
        )
    } else if picks.iter().any(|pick| pick.is_some()) && picks.iter().any(|pick| pick.is_none()) {
        format!("the wake's selectors disagree on what to restore (reported artifact {reported})")
    } else if picks.iter().any(|pick| pick.is_some()) {
        format!(
            "a wake would select the reported artifact {reported}, but its storage location \
             isn't a storage URI a wake accepts"
        )
    } else if facts.reported_uris.is_empty() {
        format!(
            "the catalog holds no ready full snapshot of the reported artifact {reported} with \
             a live storage location yet"
        )
    } else if !facts.reported_after_placement {
        format!(
            "the reported artifact {reported} was captured before the row's last placement: a \
             wake wouldn't restore it"
        )
    } else {
        format!(
            "a wake would load no snapshot from the catalog for the row (reported artifact \
             {reported})"
        )
    })
}

/// Why a `suspended` row a wake wouldn't restore `reported` for, though it
/// would restore some other capture with no tie, still holds the node: the
/// first reason, or none when the release is proven. The reported artifact
/// first, so a missing or refused copy of it is never made up for by the
/// other capture: a ready full snapshot of exactly this sandbox and
/// artifact, with a live location that parses as a storage URI, others
/// malformed or not. Then
/// neither pointer may name the node, and the row's home, its target node or
/// else its active node, must be mapped to a Kubernetes name, known and not
/// the node's. Then nothing of the row may be active anywhere. Last, both
/// selectors must pick the same other full capture, unambiguously, with an
/// artifact identity, at the same location, which parses. An overriding
/// pin isn't proof that the reported copy was superseded.
fn listed_copy_hold(node_id: NodeId, reported: Uuid, facts: &EvacuationFacts) -> Option<String> {
    if facts.reported_uris.is_empty() {
        return Some(format!(
            "the catalog holds no ready full copy of the reported artifact {reported} at a live \
             storage location"
        ));
    }
    if !facts
        .reported_uris
        .iter()
        .any(|uri| StorageUri::parse(uri).is_ok())
    {
        return Some(format!(
            "no live storage location of the reported artifact {reported} is a storage URI a \
             wake accepts"
        ));
    }
    if facts.active_node_id == Some(node_id) {
        return Some("the row is still active on this node".to_owned());
    }
    if facts.target_node_id == Some(node_id) {
        return Some("the row is still placed for this node".to_owned());
    }
    let Some(home) = facts.target_node_id.or(facts.active_node_id) else {
        return Some("the row has no home on another node".to_owned());
    };
    let Some(home_name) = facts.home_k8s_name.as_deref() else {
        return Some(format!("its home node {home} has no Kubernetes name"));
    };
    let Some(node_name) = facts.node_k8s_name.as_deref() else {
        return Some("this node has no Kubernetes name to tell its home from".to_owned());
    };
    if home_name == node_name {
        return Some(format!(
            "its home node {home} has this node's Kubernetes name {node_name}"
        ));
    }
    if facts.has_active_execution {
        return Some("the row has an active execution".to_owned());
    }
    let (Some(fresh), Some(retry)) = (&facts.fresh_pick, &facts.retry_pick) else {
        return Some("the wake's selectors disagree on what to restore".to_owned());
    };
    let Some(artifact) = fresh.artifact_id else {
        return Some("a wake would restore a snapshot with no artifact identity".to_owned());
    };
    if retry.artifact_id != Some(artifact) || artifact == reported {
        return Some("the wake's selectors would restore different captures".to_owned());
    }
    if fresh.artifact_kind.as_deref() != Some("full")
        || retry.artifact_kind.as_deref() != Some("full")
    {
        return Some(format!(
            "the capture {artifact} a wake would restore isn't a full one"
        ));
    }
    if fresh.storage_uri != retry.storage_uri {
        return Some(format!(
            "the wake's selectors would load {artifact} from different locations"
        ));
    }
    if StorageUri::parse(&fresh.storage_uri).is_err() {
        return Some(format!(
            "the location a wake would restore {artifact} from isn't a storage URI a wake accepts"
        ));
    }
    if !facts.pin_agrees_with_history {
        return Some("the pin alone does not prove the reported copy superseded".to_owned());
    }
    None
}

/// One row as [`read_facts`] decodes it: `None` columns when the row is
/// gone.
#[derive(sqlx::FromRow)]
struct FactsRow {
    lifecycle: Option<String>,
    active_node_id: Option<NodeId>,
    target_node_id: Option<NodeId>,
    runs_on_named_other_node: bool,
    pin_agrees_with_history: bool,
    claim_clock_blocked: bool,
    unordered: bool,
    newer_upload: bool,
    legacy_disagrees: bool,
    reported_after_placement: bool,
    fresh_artifact_id: Option<Uuid>,
    fresh_artifact_kind: Option<String>,
    fresh_uri: Option<String>,
    fresh_tied: Option<bool>,
    retry_artifact_id: Option<Uuid>,
    retry_artifact_kind: Option<String>,
    retry_uri: Option<String>,
    retry_tied: Option<bool>,
    reported_uris: Vec<String>,
    home_k8s_name: Option<String>,
    node_k8s_name: Option<String>,
    has_active_execution: bool,
    volume_on_node: bool,
}

/// One selector's pick from its four columns: none when it picks nothing.
pub(super) fn pick(
    artifact_id: Option<Uuid>,
    artifact_kind: Option<String>,
    uri: Option<String>,
    tied: Option<bool>,
) -> Option<WakePick> {
    uri.map(|storage_uri| WakePick {
        artifact_id,
        artifact_kind,
        storage_uri,
        tied: tied.unwrap_or(true),
    })
}

/// The facts [`decide`] needs of each of `reported`, which `node_id`
/// reported, in `reported`'s order; `None` where the row is gone. One
/// statement driven by the reported ids: each row is read by its id and its
/// snapshots probed, so the read follows the report, whatever names the
/// node. It takes no lock and writes nothing.
async fn read_facts(
    executor: impl Executor<'_>,
    node_id: NodeId,
    reported: &[ReportedEvacuation],
) -> Result<Vec<Option<EvacuationFacts>>, DbError> {
    /// `$1` = the sandbox ids, `$2` = the artifact ids, pairwise, `$3` = the
    /// node id. This read projects a claim at statement start. Pin repair
    /// instead samples its clock after acquiring the batch's row locks.
    static FACTS: LazyLock<String> = LazyLock::new(|| {
        let pin_agrees = pinned_capture_is_restore_source("s");
        let captured = capture_registered_at("listed");
        let blocked =
            fresh_restore_claim_blocked_by_clock("claimed", "claimed.lifecycle_changed_at");
        let fresh = restore_selection_join("fresh", "s", SuspendRestoreSnapshot::PlacementFresh);
        let retry = restore_selection_join(
            "retry",
            "claimed",
            SuspendRestoreSnapshot::RestoreRetrySource,
        );
        let volume_on_node = bound_volume_on_node_exists("s", "$3");
        sql!(format!(
            "SELECT s.lifecycle, s.active_node_id, s.target_node_id,
                    COALESCE(EXISTS (
                      SELECT 1 FROM sandbox_k8s_executions e
                       WHERE e.sandbox_id = s.id
                         AND e.active
                         AND e.k8s_node_name IS NOT NULL
                         AND e.k8s_node_name <>
                             (SELECT k8s_node_name FROM node_k8s WHERE node_id = $3)
                    ), FALSE) AS runs_on_named_other_node,
                    (s.current_local_artifact_id IS NOT DISTINCT FROM r.artifact_id
                     OR {pin_agrees}) AS pin_agrees_with_history,
                    {blocked} AS claim_clock_blocked,
                    COALESCE(fresh.unordered OR retry.unordered, FALSE) AS unordered,
                    fresh.newer_upload OR retry.newer_upload AS newer_upload,
                    fresh.legacy_disagrees OR retry.legacy_disagrees AS legacy_disagrees,
                    COALESCE(copies.after_placement, FALSE) AS reported_after_placement,
                    fresh.local_artifact_id AS fresh_artifact_id,
                    fresh.artifact_kind AS fresh_artifact_kind,
                    fresh.uri AS fresh_uri,
                    fresh.tied AS fresh_tied,
                    retry.local_artifact_id AS retry_artifact_id,
                    retry.artifact_kind AS retry_artifact_kind,
                    retry.uri AS retry_uri,
                    retry.tied AS retry_tied,
                    COALESCE(copies.uris, ARRAY[]::TEXT[]) AS reported_uris,
                    (SELECT k8s_node_name FROM node_k8s
                      WHERE node_id = COALESCE(s.target_node_id, s.active_node_id)
                    ) AS home_k8s_name,
                    (SELECT k8s_node_name FROM node_k8s WHERE node_id = $3) AS node_k8s_name,
                    COALESCE(EXISTS (
                      SELECT 1 FROM sandbox_k8s_executions e
                       WHERE e.sandbox_id = s.id AND e.active
                    ), FALSE) AS has_active_execution,
                    {volume_on_node} AS volume_on_node
               FROM UNNEST($1::UUID[], $2::UUID[]) WITH ORDINALITY
                    AS r(sandbox_id, artifact_id, n)
               LEFT JOIN sandboxes s ON s.id = r.sandbox_id
               LEFT JOIN LATERAL (
                 SELECT array_agg(loc.storage_connection_string) AS uris,
                        bool_or(s.placement_changed_at IS NULL
                                OR {captured} >= s.placement_changed_at) AS after_placement
                   FROM snapshots listed
                   JOIN snapshot_storage_locations loc ON loc.snapshot_id = listed.id
                  WHERE listed.sandbox_id = s.id
                    AND listed.local_artifact_id = r.artifact_id
                    AND listed.type = 'full' AND listed.artifact_kind = 'full'
                    AND listed.state = 'ready' AND loc.orphaned_at IS NULL
               ) copies ON TRUE
               LEFT JOIN LATERAL (
                 SELECT s.id, 'restoring'::TEXT AS lifecycle, statement_timestamp() AS lifecycle_changed_at,
                        s.placement_changed_at, s.current_local_artifact_id,
                        s.current_local_artifact_kind
                  WHERE s.lifecycle = 'suspended'
               ) claimed ON TRUE
               {fresh}
               {retry}
              ORDER BY r.n"
        ))
    });
    if reported.is_empty() {
        return Ok(Vec::new());
    }
    let (sandbox_ids, artifact_ids): (Vec<Uuid>, Vec<Uuid>) = reported
        .iter()
        .map(|entry| (entry.sandbox_id.as_uuid(), entry.artifact_id))
        .unzip();
    let rows: Vec<FactsRow> = sqlx::query_as(sqlx::AssertSqlSafe(FACTS.as_str()))
        .bind(sandbox_ids)
        .bind(artifact_ids)
        .bind(node_id)
        .fetch_all(executor.into_sqlx())
        .await?;
    Ok(rows
        .into_iter()
        .map(|row| {
            let lifecycle = row.lifecycle?;
            Some(EvacuationFacts {
                lifecycle: lifecycle.parse(),
                active_node_id: row.active_node_id,
                target_node_id: row.target_node_id,
                runs_on_named_other_node: row.runs_on_named_other_node,
                pin_agrees_with_history: row.pin_agrees_with_history,
                claim_clock_blocked: row.claim_clock_blocked,
                unordered: row.unordered,
                newer_upload: row.newer_upload,
                legacy_disagrees: row.legacy_disagrees,
                reported_after_placement: row.reported_after_placement,
                fresh_pick: pick(
                    row.fresh_artifact_id,
                    row.fresh_artifact_kind,
                    row.fresh_uri,
                    row.fresh_tied,
                ),
                retry_pick: pick(
                    row.retry_artifact_id,
                    row.retry_artifact_kind,
                    row.retry_uri,
                    row.retry_tied,
                ),
                reported_uris: row.reported_uris,
                home_k8s_name: row.home_k8s_name,
                node_k8s_name: row.node_k8s_name,
                has_active_execution: row.has_active_execution,
                volume_on_node: row.volume_on_node,
            })
        })
        .collect())
}

/// Whether each of `reported`, the evacuations a sealed `node_id` reported,
/// still needs the node, in `reported`'s order: `read_facts` for the whole
/// report, then `decide` for each.
pub async fn evacuation_verdicts(
    executor: impl Executor<'_>,
    node_id: NodeId,
    reported: &[ReportedEvacuation],
) -> Result<Vec<EvacuationVerdict>, DbError> {
    let facts = read_facts(executor, node_id, reported).await?;
    Ok(reported
        .iter()
        .zip(facts)
        .map(|(entry, facts)| decide(node_id, entry.artifact_id, facts.as_ref()))
        .collect())
}

#[cfg(test)]
mod tests;
