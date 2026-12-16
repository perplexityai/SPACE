//! What a v2 drain's terminate reads and writes of the sandbox rows
//! and executions that still name its node.
//!
//! A v2 drain fences a node for termination on its fresh, finished report
//! alone: rows and executions that still name it don't hold the fence. Its
//! row is deleted only once nothing names it ([`node_references`],
//! [`node_unreferenced`](pplx_space_sandbox_residency::node_unreferenced)): no
//! non-terminal row's `active_node_id` or `target_node_id`, and no active
//! execution on its Kubernetes name. A refused check names what holds the
//! node, and the drain lets the node go instead, retiring the executions of
//! its `suspended` rows
//! ([`retire_terminated_node_executions`]): the machine is gone.
//!
//! The pin repair ([`pin_repair`]) releases the `suspended` rows that still
//! name a sealed node once a user wake would restore each of them
//! elsewhere, from the catalog, exactly as it would on the node, and retires
//! their executions on it. The drain's terminate doesn't run it; the
//! readiness check's preview reads its proof. A released suspended row keeps
//! its lifecycle, is placed nowhere, and its next wake restores it on any
//! node.
//!
//! While the node drains, and on the terminating tick's fresh answer the
//! fence follows, [`evacuation_verdict`] answers whether each sandbox the
//! sealed node reports finished still needs it, for the whole report in one
//! read.
//!
//! The readiness check's [`preview_node_references`] reads the same
//! holders, read-only, and answers whether the pin repair would release
//! each one by the same read and proof ([`pin_repair`]) the repair's batch
//! runs on the rows it locks.

use std::collections::{HashMap, HashSet};
use std::sync::LazyLock;

use pplx_space_accounts::NodeId;
use pplx_space_node_model::SubstrateKind;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_portability::{capture_registered_at, no_newer_full_capture};
use pplx_space_sandbox_residency::{
    active_node_reference, k8s_execution_reference, target_node_reference,
};
use pplx_space_sql_locator::sql;
use uuid::Uuid;

pub mod evacuation_verdict;
pub mod pin_repair;

/// What still names a node, as [`node_references`] reads it: each list holds
/// up to the read's limit of sandbox ids, by id.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NodeReferences {
    /// Rows outside `failed` and `deleted` whose `active_node_id` names the
    /// node.
    pub active: Vec<SandboxId>,
    /// Rows outside `failed` and `deleted` whose `target_node_id` names the
    /// node.
    pub target: Vec<SandboxId>,
    /// Sandboxes with an active execution on the node's Kubernetes name.
    pub executions: Vec<SandboxId>,
}

impl NodeReferences {
    pub fn is_empty(&self) -> bool {
        self.active.is_empty() && self.target.is_empty() && self.executions.is_empty()
    }
}

impl std::fmt::Display for NodeReferences {
    /// Each guard that holds the node, with its ids: `active_node_id held by
    /// <ids>; ...`.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut first = true;
        for (guard, ids) in [
            ("active_node_id", &self.active),
            ("target_node_id", &self.target),
            ("active execution", &self.executions),
        ] {
            if ids.is_empty() {
                continue;
            }
            if !first {
                f.write_str("; ")?;
            }
            first = false;
            write!(f, "{guard} held by ")?;
            for (n, id) in ids.iter().enumerate() {
                if n > 0 {
                    f.write_str(",")?;
                }
                write!(f, "{id}")?;
            }
        }
        Ok(())
    }
}

/// `$1` = node id, `$2` = its Kubernetes name, `$3` = the limit of each list.
pub(crate) static NODE_REFERENCES: LazyLock<String> = LazyLock::new(|| {
    let active = active_node_reference("s", "$1");
    let target = target_node_reference("s", "$1");
    let execution = k8s_execution_reference("e", "$2");
    sql!(format!(
        "(SELECT 'active', id FROM sandboxes s
           WHERE {active}
           ORDER BY id
           LIMIT $3)
         UNION ALL
         (SELECT 'target', id FROM sandboxes s
           WHERE {target}
           ORDER BY id
           LIMIT $3)
         UNION ALL
         (SELECT 'execution', sandbox_id FROM sandbox_k8s_executions e
           WHERE {execution}
           ORDER BY sandbox_id
           LIMIT $3)"
    ))
});

/// What still names `node_id` (Kubernetes name `k8s_node_name`), by the
/// guards of
/// [`node_unreferenced`](pplx_space_sandbox_residency::node_unreferenced):
/// up to `limit` sandbox ids of each, by id. A read: it takes no lock. Empty
/// is what that fragment reads as TRUE at the same snapshot.
pub async fn node_references(
    executor: impl Executor<'_>,
    node_id: NodeId,
    k8s_node_name: Option<&str>,
    limit: u32,
) -> Result<NodeReferences, DbError> {
    let rows: Vec<(String, SandboxId)> =
        sqlx::query_as(sqlx::AssertSqlSafe(NODE_REFERENCES.as_str()))
            .bind(node_id)
            .bind(k8s_node_name)
            .bind(i64::from(limit))
            .fetch_all(executor.into_sqlx())
            .await?;
    let mut references = NodeReferences::default();
    for (guard, sandbox_id) in rows {
        match guard.as_str() {
            "active" => references.active.push(sandbox_id),
            "target" => references.target.push(sandbox_id),
            _ => references.executions.push(sandbox_id),
        }
    }
    Ok(references)
}

/// Retire the active executions of `suspended` sandboxes on the Kubernetes
/// name of `node_id`, a fenced v2 node whose drain lets it go once its
/// machine is terminated, as `forgotten`, the pod-tracking write-off state,
/// without checking that each pod is gone: the machine's termination took
/// them. It takes every such execution, not only those of rows whose
/// capture the pin repair would prove. Left active, one in a fresh-ownership
/// state can keep a wake's restore claim refused for the restore ownership
/// window, and stays active for good while the suspended-execution reaper is
/// off. The
/// caller holds the node's row lock, so the name can't move under it. Writes
/// no `sandboxes` row: each sandbox keeps its lifecycle and pins.
///
/// An execution of a sandbox in any other lifecycle is left as it is, as is
/// one on another name. Its pod is gone with the machine, and the path that
/// owns that lifecycle handles it as on any other lost node: the orphaned
/// sandbox reconciler resolves a live-pod lifecycle by its missing pod, and a
/// stop's execution stays active by design until a start or delete retires
/// it. Retiring one of those would move a live-pod row from the reconciler's
/// missing-pod path onto its forgotten-execution path, which has no lost
/// outcome. Returns how many it retired.
pub async fn retire_terminated_node_executions(
    executor: impl Executor<'_>,
    node_id: NodeId,
) -> Result<u64, DbError> {
    Ok(sqlx::query(RETIRE_TERMINATED_NODE_EXECUTIONS)
        .bind(node_id)
        .execute(executor.into_sqlx())
        .await?
        .rows_affected())
}

/// `$1` = node id. The same write-off as the pin repair's
/// ([`pin_repair`]), for every active execution on the node's name whose
/// sandbox is `suspended`: `idx_k8s_executions_node_active_sandbox` reads
/// the name's active executions as one range, and each one's sandbox by its
/// primary key.
const RETIRE_TERMINATED_NODE_EXECUTIONS: &str = sql!(
    "UPDATE sandbox_k8s_executions
            SET active = FALSE,
                state = 'forgotten',
                pod_ip = NULL,
                terminated_at = COALESCE(terminated_at, NOW()),
                updated_at = NOW()
          WHERE active
            AND k8s_node_name = (SELECT k8s_node_name FROM node_k8s WHERE node_id = $1)
            AND EXISTS (
                SELECT 1 FROM sandboxes s
                 WHERE s.id = sandbox_k8s_executions.sandbox_id
                   AND s.lifecycle = 'suspended'
            )"
);

/// Evidence for one sandbox in the union of references that keep a v2
/// node's row from deletion.
/// Execution-only holders survive even when there is no sandbox row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreviewNodeReference {
    pub sandbox_id: SandboxId,
    pub lifecycle: Option<
        Result<crate::StoredSandboxLifecycle, pplx_space_sandbox_model::SandboxLifecycleParseError>,
    >,
    pub active_node_id: Option<NodeId>,
    pub target_node_id: Option<NodeId>,
    pub holds_active: bool,
    pub holds_target: bool,
    /// Counts include every active execution, including unnamed executions.
    pub active_executions: i64,
    pub executions_on_node: i64,
    /// Zero when the caller supplies no recorded Kubernetes node name.
    pub executions_on_other_named_nodes: i64,
    pub executions_without_node: i64,
    pub restore_in_flight: bool,
    pub activation_in_flight: bool,
    /// A current full suspend capture from the running generation on this
    /// node is still uploading. Not evidence that the node can be released.
    pub suspend_upload_pending: bool,
    /// The pin repair would release this row ([`pin_repair`]), clearing its
    /// active and target placement: the proof its batch releases by holds on
    /// this read. False for execution-only holders, even if their snapshot
    /// is durable.
    pub releases_placement: bool,
    /// The row's newest active execution on the node's name: the one the
    /// release would retire, and only if `releases_placement`.
    pub source_execution_id: Option<Uuid>,
}

/// One page by sandbox ID. Only `next == None` completes the read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreviewNodeReferences {
    pub rows: Vec<PreviewNodeReference>,
    /// The first ID not yet checked, inclusive.
    pub next: Option<SandboxId>,
}

#[derive(sqlx::FromRow)]
struct PreviewRow {
    sandbox_id: SandboxId,
    lifecycle: Option<String>,
    active_node_id: Option<NodeId>,
    target_node_id: Option<NodeId>,
    holds_active: bool,
    holds_target: bool,
    active_executions: i64,
    executions_on_node: i64,
    executions_on_other_named_nodes: i64,
    executions_without_node: i64,
    restore_in_flight: bool,
    activation_in_flight: bool,
    suspend_upload_pending: bool,
    source_execution_id: Option<Uuid>,
}

/// Read one pin-repair batch of distinct holders starting at `from` (inclusive,
/// `None` for the first page). Follow `next` in the same read-only snapshot.
/// Uses the exact three guards of [`node_references`]; differential PG tests
/// pin their equivalence. Then answers, for the holders read, whether the
/// pin repair would release each: one read of their facts and the repair's
/// own proof ([`pin_repair`]), with `listed` the full capture the node's
/// report lists evacuated for each sandbox it lists, which the caller has
/// parsed and checked. No writes or row locks. The caller must pass its
/// open transaction; the API should pass the registered node ID and
/// recorded Kubernetes name, read in the same short read-only snapshot as
/// this evidence and its pool/evacuation reads. A name mismatch is not
/// resolved here; `None` matches no named executions. This evidence is
/// advisory: the drain doesn't act on it, and termination runs its own
/// fence on the node's fresh report.
pub async fn preview_node_references<C>(
    tx: &mut C,
    node_id: NodeId,
    k8s_node_name: Option<&str>,
    listed: &HashMap<SandboxId, Uuid>,
    execution_ownership_ttl_secs: i64,
    from: Option<SandboxId>,
) -> Result<PreviewNodeReferences, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    static PREVIEW: LazyLock<String> = LazyLock::new(|| {
        let restore_owner = restore_owner("$3");
        let activation_owner = activation_owner();
        let active = active_node_reference("s", "$1");
        let target = target_node_reference("s", "$1");
        let execution = k8s_execution_reference("e", "$2");
        let source_execution = source_execution_query("refs.id", "$2");
        let captured = capture_registered_at("sn");
        let current = no_newer_full_capture("s", "sn");
        // Each ordered index range need only contribute a page of distinct
        // IDs. Deduplicate across guards before paging the union, and keep
        // execution-only IDs even without a matching sandbox row.
        sql!(format!(
            "SELECT refs.id AS sandbox_id, s.lifecycle, s.active_node_id, s.target_node_id,
                    COALESCE({active}, FALSE) AS holds_active,
                    COALESCE({target}, FALSE) AS holds_target,
                    executions.total AS active_executions,
                    executions.here AS executions_on_node,
                    executions.elsewhere AS executions_on_other_named_nodes,
                    executions.unnamed AS executions_without_node,
                    executions.restoring AS restore_in_flight,
                    executions.activating AS activation_in_flight,
                    CASE WHEN executions.running_generation IS NOT NULL
                              AND s.managed_by = $6 AND s.placement = 'on_node'
                              AND (s.restore_lease_expires_at IS NULL OR s.restore_lease_expires_at <= NOW())
                         THEN EXISTS (
                             SELECT 1 FROM snapshots sn
                              WHERE sn.sandbox_id = s.id AND sn.source_node_id = $1
                                AND sn.generation = executions.running_generation
                                AND sn.state = 'creating' AND sn.type = 'full'
                                AND sn.artifact_kind = 'full' AND sn.artifact_origin = 'suspend'
                                AND sn.local_artifact_id IS NOT NULL
                                AND {captured} >= GREATEST(s.lifecycle_changed_at, s.placement_changed_at,
                                                          s.last_command_at, s.last_access_at)
                                AND {current}
                         ) ELSE FALSE END AS suspend_upload_pending,
                    ({source_execution}) AS source_execution_id
               FROM (
                   (SELECT id FROM sandboxes s WHERE {active} AND id >= $5
                    ORDER BY id LIMIT $4)
                   UNION
                   (SELECT id FROM sandboxes s WHERE {target} AND id >= $5
                    ORDER BY id LIMIT $4)
                   UNION
                   (SELECT DISTINCT sandbox_id FROM sandbox_k8s_executions e
                     WHERE {execution} AND sandbox_id >= $5
                     ORDER BY sandbox_id LIMIT $4)
                   ORDER BY id LIMIT $4
               ) refs
               LEFT JOIN sandboxes s ON s.id = refs.id
               CROSS JOIN LATERAL (
                   SELECT COUNT(*) AS total,
                          COUNT(*) FILTER (WHERE {execution}) AS here,
                          COUNT(*) FILTER (WHERE e.k8s_node_name <> $2) AS elsewhere,
                          COUNT(*) FILTER (WHERE e.k8s_node_name IS NULL) AS unnamed,
                          MAX(e.generation) FILTER (WHERE {execution} AND e.state = 'running') AS running_generation,
                          COALESCE(BOOL_OR({restore_owner}), FALSE) AS restoring,
                          COALESCE(BOOL_OR({activation_owner}), FALSE) AS activating
                     FROM sandbox_k8s_executions e
                    WHERE e.sandbox_id = refs.id AND e.active
               ) executions
              ORDER BY refs.id"
        ))
    });
    let mut rows: Vec<PreviewRow> = sqlx::query_as(sqlx::AssertSqlSafe(PREVIEW.as_str()))
        .bind(node_id)
        .bind(k8s_node_name)
        .bind(execution_ownership_ttl_secs)
        .bind(i64::from(pin_repair::MAX_REPAIR_BATCH) + 1)
        .bind(from.map_or(Uuid::nil(), |id| id.as_uuid()))
        .bind(SubstrateKind::Kubernetes)
        .fetch_all((&mut *tx).into_sqlx())
        .await?;
    let next = if rows.len() > pin_repair::MAX_REPAIR_BATCH as usize {
        rows.pop().map(|row| row.sandbox_id)
    } else {
        None
    };
    let ids: Vec<Uuid> = rows.iter().map(|row| row.sandbox_id.as_uuid()).collect();
    let released: HashSet<SandboxId> = pin_repair::read_and_decide(
        &mut *tx,
        node_id,
        &ids,
        listed,
        execution_ownership_ttl_secs,
    )
    .await?
    .into_iter()
    .filter_map(|(sandbox_id, repair)| {
        (repair == pin_repair::Repair::Release).then_some(sandbox_id)
    })
    .collect();
    Ok(PreviewNodeReferences {
        next,
        rows: rows
            .into_iter()
            .map(|row| PreviewNodeReference {
                sandbox_id: row.sandbox_id,
                lifecycle: row.lifecycle.map(|value| value.parse()),
                active_node_id: row.active_node_id,
                target_node_id: row.target_node_id,
                holds_active: row.holds_active,
                holds_target: row.holds_target,
                active_executions: row.active_executions,
                executions_on_node: row.executions_on_node,
                executions_on_other_named_nodes: row.executions_on_other_named_nodes,
                executions_without_node: row.executions_without_node,
                restore_in_flight: row.restore_in_flight,
                activation_in_flight: row.activation_in_flight,
                suspend_upload_pending: row.suspend_upload_pending,
                releases_placement: released.contains(&row.sandbox_id),
                source_execution_id: row.source_execution_id,
            })
            .collect(),
    })
}

fn source_execution_query(sandbox: &str, name: &str) -> String {
    let execution = k8s_execution_reference("e", name);
    format!(
        "SELECT e.id FROM sandbox_k8s_executions e
          WHERE e.sandbox_id = {sandbox} AND {execution}
          ORDER BY e.generation DESC LIMIT 1"
    )
}

/// Ownership predicates over active executions (alias `e`): the preview
/// aggregates them by holder ID, while the repair's facts use EXISTS
/// ([`restore_in_flight`], [`activation_in_flight`]).
fn restore_owner(ttl_param: &str) -> String {
    format!(
        "e.state IN ('creating', 'created', 'recovering', 'running')
         AND e.updated_at > NOW() - make_interval(secs => {ttl_param})"
    )
}

fn activation_owner() -> &'static str {
    "e.activation_attempt_expires_at > NOW()"
}

/// Boolean SQL fragment over the row aliased `s`: a restore of it may be in
/// flight: an active execution in `creating`, `created`, `recovering` or
/// `running` updated within `ttl_param` seconds, the window a restore's
/// execution owns the row for ([`restore_owner`]).
fn restore_in_flight(ttl_param: &str) -> String {
    let owner = restore_owner(ttl_param);
    format!(
        "EXISTS (
             SELECT 1
               FROM sandbox_k8s_executions e
              WHERE e.sandbox_id = s.id
                AND e.active
                AND {owner}
         )"
    )
}

/// Boolean SQL fragment over the row aliased `s`: an activation of it is in
/// flight: an active execution whose activation attempt hasn't expired
/// ([`activation_owner`]).
fn activation_in_flight() -> String {
    let owner = activation_owner();
    format!(
        "EXISTS (
             SELECT 1
               FROM sandbox_k8s_executions e
              WHERE e.sandbox_id = s.id
                AND e.active
                AND {owner}
         )"
    )
}

#[cfg(test)]
mod tests;
