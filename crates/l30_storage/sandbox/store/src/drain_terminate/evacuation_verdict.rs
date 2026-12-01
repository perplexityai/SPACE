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
//! the artifact the node reported, from the catalog
//! ([`wake_selected_storage_uri`]): a ready full snapshot of it with a live
//! storage location that parses as a storage URI, the row's marked artifact
//! if it marks one, taken at or after its placement clock, and its newest
//! full snapshot. A ready copy of
//! another artifact never stands in for the reported one: the node may hold
//! a newer capture than the catalog's. Any other row is released only when
//! it is gone or terminal, or when an active execution of it is bound to
//! another node by name; a placement elsewhere alone doesn't prove the
//! sandbox has left the node.

use std::sync::LazyLock;

use pplx_space_accounts::NodeId;
use pplx_space_artifact_model::StorageUri;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle, SandboxLifecycleParseError};
use pplx_space_sandbox_portability::{full_artifact_restorable, wake_selected_storage_uri};
use pplx_space_sql_locator::sql;
use uuid::Uuid;

use crate::StoredSandboxLifecycle;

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
}

/// The row's marked artifact (`current_local_artifact_id`) beside the
/// reported one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Pin {
    /// The row marks no artifact.
    None,
    /// The row marks the reported artifact.
    Reported,
    /// The row marks this other artifact.
    Other(Uuid),
}

/// The facts of one row [`decide`] answers from, as [`read_facts`] reads
/// them.
#[derive(Clone, Debug, PartialEq, Eq)]
struct EvacuationFacts {
    /// The stored lifecycle, or why it doesn't parse.
    lifecycle: Result<StoredSandboxLifecycle, SandboxLifecycleParseError>,
    active_node_id: Option<NodeId>,
    target_node_id: Option<NodeId>,
    pin: Pin,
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
    /// The storage connection string a user wake would load, unvalidated,
    /// when it would restore exactly the reported artifact
    /// ([`wake_selected_storage_uri`]).
    selected_storage_uri: Option<String>,
}

impl EvacuationFacts {
    /// A user wake would restore exactly the reported artifact: it selects
    /// it, and the location it would load parses as a storage URI, as the
    /// wake requires before it hands the location to a node.
    fn wake_selects_reported(&self) -> bool {
        self.selected_storage_uri
            .as_deref()
            .is_some_and(|uri| StorageUri::parse(uri).is_ok())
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
        SandboxLifecycle::Suspended => suspended(reported, facts),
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

/// [`decide`]'s `suspended` branch: released only when a user wake would
/// restore exactly `reported`; otherwise the first thing that keeps it from
/// doing so.
fn suspended(reported: Uuid, facts: &EvacuationFacts) -> EvacuationVerdict {
    use EvacuationVerdict::{Holds, Released};
    if facts.wake_selects_reported() {
        return Released(ReleaseReason::Durable);
    }
    Holds(if facts.selected_storage_uri.is_some() {
        format!(
            "a wake would select the reported artifact {reported}, but its storage location \
             isn't a storage URI a wake accepts"
        )
    } else if !facts.reported_restorable {
        format!(
            "the catalog holds no ready full snapshot of the reported artifact {reported} with \
             a live storage location yet"
        )
    } else if let Pin::Other(marked) = facts.pin {
        format!(
            "the row marks artifact {marked}, not the reported artifact {reported}: a wake \
             would restore {marked}"
        )
    } else if !facts.reported_after_placement {
        format!(
            "the reported artifact {reported} was captured before the row's last placement: a \
             wake wouldn't restore it"
        )
    } else {
        format!(
            "a newer full snapshot than the reported artifact {reported} exists: a wake \
             wouldn't restore it"
        )
    })
}

/// One row as [`read_facts`] decodes it: `None` columns when the row is
/// gone.
#[derive(sqlx::FromRow)]
struct FactsRow {
    lifecycle: Option<String>,
    active_node_id: Option<NodeId>,
    target_node_id: Option<NodeId>,
    current_local_artifact_id: Option<Uuid>,
    runs_on_named_other_node: bool,
    reported_restorable: bool,
    reported_after_placement: bool,
    selected_storage_uri: Option<String>,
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
        let selected_uri = wake_selected_storage_uri("s", "r.artifact_id");
        sql!(format!(
            "SELECT s.lifecycle, s.active_node_id, s.target_node_id,
                    s.current_local_artifact_id,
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
                    {selected_uri} AS selected_storage_uri
               FROM UNNEST($1::UUID[], $2::UUID[]) WITH ORDINALITY
                    AS r(sandbox_id, artifact_id, n)
               LEFT JOIN sandboxes s ON s.id = r.sandbox_id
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
        .zip(reported)
        .map(|(row, entry)| {
            let lifecycle = row.lifecycle?;
            Some(EvacuationFacts {
                lifecycle: lifecycle.parse(),
                active_node_id: row.active_node_id,
                target_node_id: row.target_node_id,
                pin: match row.current_local_artifact_id {
                    None => Pin::None,
                    Some(pin) if pin == entry.artifact_id => Pin::Reported,
                    Some(pin) => Pin::Other(pin),
                },
                runs_on_named_other_node: row.runs_on_named_other_node,
                reported_restorable: row.reported_restorable,
                reported_after_placement: row.reported_after_placement,
                selected_storage_uri: row.selected_storage_uri,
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
