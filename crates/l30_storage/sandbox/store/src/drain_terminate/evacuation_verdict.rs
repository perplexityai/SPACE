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
//! A `suspended` row is released only when a user wake would restore exactly
//! the artifact the node reported, from the catalog: the facts read carry
//! what each suspend restore selector would load for the row, by the real
//! selection ([`crate::restore_source::suspend_restore_candidate`], newest by
//! snapshot timestamp), the placement-fresh one on the row as it is and the
//! restore-retry one as a user wake's claim leaves it. Both must pick the
//! reported artifact, with no other candidate tied at the same timestamp,
//! at a location that parses as a storage URI. That is what the catalog's
//! selection picks: a wake skips it only when the current pod, a
//! still-active execution's, carries the restore storage URI annotation, a
//! remote storage URI, which it reuses; a pod with only the source-node
//! annotation still takes the URI from the catalog. The verdict doesn't ask
//! that no active execution is left: one on another node's name, or with no
//! node name, keeps its pod, whose restore storage URI annotation a wake
//! reuses when the pod has one. The pick is compared
//! with the report after it is made: a ready copy of another artifact never
//! stands
//! in for the reported one, since the node may hold
//! a newer capture than the catalog's, with one exception: when both
//! selectors agree on one other full capture, the row is released only if
//! the catalog also proves the reported artifact itself durable, at a live
//! location that parses as a storage URI, and the row is homed on a
//! concrete other node, under another Kubernetes name, with nothing active
//! anywhere ([`ReleaseReason::ReportedCopyDurable`]). No timestamp decides
//! that release: the reported capture may be newer than the one a wake
//! loads. Both stay in the catalog, and retention may later remove the
//! reported one, never the one a wake loads. Any other row is released only
//! when it is gone or terminal, or when an active execution of it is bound
//! to another node by name; a placement elsewhere alone doesn't prove the
//! sandbox has left the node.

use std::sync::LazyLock;

use pplx_space_accounts::NodeId;
use pplx_space_artifact_model::StorageUri;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle, SandboxLifecycleParseError};
use pplx_space_sandbox_portability::full_artifact_restorable;
use pplx_space_sql_locator::sql;
use uuid::Uuid;

use crate::StoredSandboxLifecycle;
use crate::restore_source::{SuspendRestoreSnapshot, suspend_restore_candidate};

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

/// What one suspend restore selector would load for the row, as the real
/// selection picks it ([`crate::restore_source::suspend_restore_candidate`],
/// newest by snapshot timestamp).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct WakePick {
    /// The picked snapshot's local artifact, and its kind.
    pub(super) artifact_id: Option<Uuid>,
    pub(super) artifact_kind: Option<String>,
    /// Its storage connection string, unvalidated.
    pub(super) storage_uri: String,
    /// Another candidate shares its timestamp with another artifact, kind
    /// or location: the selection's order can't say which a wake loads.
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
    /// The catalog holds the reported artifact as a ready full snapshot
    /// with a live storage location ([`full_artifact_restorable`]).
    reported_restorable: bool,
    /// Such a snapshot was taken at or after the row's placement clock, or
    /// the row has none.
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
    if facts.wake_restores(reported) {
        return Released(ReleaseReason::Durable);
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
            None => Released(ReleaseReason::ReportedCopyDurable),
            Some(why) => Holds(format!("{held}, and {why}")),
        };
    }
    Holds(if tied {
        format!(
            "a wake could load more than one capture taken at the same time, so it may not \
             restore the reported artifact {reported}"
        )
    } else if picks.iter().any(|pick| pick.is_some()) && picks.iter().any(|pick| pick.is_none()) {
        format!("the wake's selectors disagree on what to restore (reported artifact {reported})")
    } else if picks.iter().any(|pick| pick.is_some()) {
        format!(
            "a wake would select the reported artifact {reported}, but its storage location \
             isn't a storage URI a wake accepts"
        )
    } else if !facts.reported_restorable {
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
/// artifact identity, at the same location, which parses. No timestamp is
/// compared.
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
    reported_restorable: bool,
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

/// A `LEFT JOIN LATERAL` named `name` that runs `selector`'s real selection
/// for the `sandboxes`-shaped row aliased `sandbox`: its newest candidate by
/// snapshot timestamp, and whether another candidate ties it with another
/// artifact, kind or location.
pub(super) fn selection(name: &str, sandbox: &str, selector: SuspendRestoreSnapshot) -> String {
    let candidate = suspend_restore_candidate(selector, sandbox, "sn", "ssl");
    format!(
        "LEFT JOIN LATERAL (
             SELECT top.local_artifact_id, top.artifact_kind, top.uri,
                    EXISTS (
                      SELECT 1
                        FROM snapshots sn
                        JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = sn.id
                       WHERE sn.sandbox_id = {sandbox}.id
                         AND {candidate}
                         AND sn.timestamp = top.timestamp
                         AND (sn.local_artifact_id, sn.artifact_kind, ssl.storage_connection_string)
                             IS DISTINCT FROM (top.local_artifact_id, top.artifact_kind, top.uri)
                    ) AS tied
               FROM (
                 SELECT sn.timestamp, sn.local_artifact_id, sn.artifact_kind,
                        ssl.storage_connection_string AS uri
                   FROM snapshots sn
                   JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = sn.id
                  WHERE sn.sandbox_id = {sandbox}.id
                    AND {candidate}
                  ORDER BY sn.timestamp DESC
                  LIMIT 1
               ) top
         ) {name} ON TRUE"
    )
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
    /// node id.
    static FACTS: LazyLock<String> = LazyLock::new(|| {
        let restorable = full_artifact_restorable("s.id", "r.artifact_id");
        let after_placement = "EXISTS (
                 SELECT 1
                   FROM snapshots placed
                   JOIN snapshot_storage_locations placed_storage
                     ON placed_storage.snapshot_id = placed.id
                  WHERE placed.sandbox_id = s.id
                    AND placed.type = 'full'
                    AND placed.local_artifact_id = r.artifact_id
                    AND placed.artifact_kind = 'full'
                    AND placed.state = 'ready'
                    AND placed_storage.orphaned_at IS NULL
                    AND (s.placement_changed_at IS NULL
                         OR placed.timestamp >= s.placement_changed_at)
             )";
        let fresh = selection("fresh", "s", SuspendRestoreSnapshot::PlacementFresh);
        let retry = selection(
            "retry",
            "claimed",
            SuspendRestoreSnapshot::RestoreRetrySource,
        );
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
                    COALESCE({restorable}, FALSE) AS reported_restorable,
                    COALESCE({after_placement}, FALSE) AS reported_after_placement,
                    fresh.local_artifact_id AS fresh_artifact_id,
                    fresh.artifact_kind AS fresh_artifact_kind,
                    fresh.uri AS fresh_uri,
                    fresh.tied AS fresh_tied,
                    retry.local_artifact_id AS retry_artifact_id,
                    retry.artifact_kind AS retry_artifact_kind,
                    retry.uri AS retry_uri,
                    retry.tied AS retry_tied,
                    ARRAY(
                      SELECT listed_storage.storage_connection_string
                        FROM snapshots listed
                        JOIN snapshot_storage_locations listed_storage
                          ON listed_storage.snapshot_id = listed.id
                       WHERE listed.sandbox_id = s.id
                         AND listed.local_artifact_id = r.artifact_id
                         AND listed.type = 'full'
                         AND listed.artifact_kind = 'full'
                         AND listed.state = 'ready'
                         AND listed_storage.orphaned_at IS NULL
                       ORDER BY listed_storage.storage_connection_string
                    ) AS reported_uris,
                    (SELECT k8s_node_name FROM node_k8s
                      WHERE node_id = COALESCE(s.target_node_id, s.active_node_id)
                    ) AS home_k8s_name,
                    (SELECT k8s_node_name FROM node_k8s WHERE node_id = $3) AS node_k8s_name,
                    COALESCE(EXISTS (
                      SELECT 1 FROM sandbox_k8s_executions e
                       WHERE e.sandbox_id = s.id AND e.active
                    ), FALSE) AS has_active_execution
               FROM UNNEST($1::UUID[], $2::UUID[]) WITH ORDINALITY
                    AS r(sandbox_id, artifact_id, n)
               LEFT JOIN sandboxes s ON s.id = r.sandbox_id
               LEFT JOIN LATERAL (
                 SELECT s.id, 'restoring'::TEXT AS lifecycle, NOW() AS lifecycle_changed_at,
                        s.placement_changed_at, s.current_local_artifact_id,
                        s.current_local_artifact_kind, s.current_local_artifact_origin
                  WHERE s.id IS NOT NULL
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
                reported_restorable: row.reported_restorable,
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
