//! What a v2 drain's terminate reads and writes of the sandbox rows
//! and executions that still name its node.
//!
//! A node is terminated, and its row deleted, only once nothing names it
//! ([`node_references`],
//! [`node_unreferenced`](pplx_space_sandbox_residency::node_unreferenced)): no
//! non-terminal row's `active_node_id` or `target_node_id`, and no active
//! execution on its Kubernetes name. A refused check names what holds the
//! node. A released row's execution on the node is retired
//! ([`retire_source_execution`]).
//!
//! Before that check, the terminate's fence transaction cleans up
//! the references of rows that no longer need the sealed, drained node, the
//! only sandbox-row writes a v2 drain's controller makes: it releases the
//! `suspended` rows that still name it ([`release_durable_suspended`]): a
//! durable snapshot holds their state, and no restore or activation of
//! theirs is in flight. Rows suspended before the drain, which the node
//! never evacuates, are among them. A released suspended row keeps its
//! lifecycle, is placed nowhere, and its next wake restores it on any node.
//! A v2 drain never moves a stopped sandbox: nothing here writes a stopped
//! row, and one that still names the node holds it. The drained tick counts
//! as evacuated exactly the rows the release would take
//! ([`releasable_suspended_rows_naming`]).
//!
//! Earlier, while the node drains, [`evacuation_verdict`] answers whether a
//! sandbox the node reported evacuated still needs it.

use std::sync::LazyLock;

use pplx_space_accounts::NodeId;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_portability::snapshot_durable_for_source_release;
use pplx_space_sandbox_residency::{
    active_node_reference, k8s_execution_reference, target_node_reference,
};
use pplx_space_sql_locator::sql;
use uuid::Uuid;

pub mod evacuation_verdict;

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
    static QUERY: LazyLock<String> = LazyLock::new(|| {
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
    let rows: Vec<(String, SandboxId)> = sqlx::query_as(sqlx::AssertSqlSafe(QUERY.as_str()))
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

/// Evidence for one sandbox in the terminate fence's union of references.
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
    /// The live release would clear this row's active and target placement.
    /// False for execution-only holders, even if their snapshot is durable.
    pub releases_placement: bool,
    /// Only this execution would be retired, and only if `releases_placement`.
    pub source_execution_id: Option<Uuid>,
}

/// A bounded prefix by sandbox ID. Overflow means this is incomplete evidence,
/// never a readiness verdict. A zero limit still probes for overflow.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreviewNodeReferences {
    pub rows: Vec<PreviewNodeReference>,
    pub overflow: bool,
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
    releases_placement: bool,
    source_execution_id: Option<Uuid>,
}

/// Read at most `limit` distinct holders and probe one more for overflow.
/// Uses the exact three guards of [`node_references`]; differential PG tests
/// pin their equivalence. No writes or row locks. The API should pass the
/// registered node ID and recorded Kubernetes name, read in the same short
/// read-only snapshot as this evidence and its pool/evacuation reads. A name
/// mismatch is not resolved here; `None` matches no named executions.
/// This evidence is advisory: termination must still run its mutating fence.
pub async fn preview_node_references(
    executor: impl Executor<'_>,
    node_id: NodeId,
    k8s_node_name: Option<&str>,
    execution_ownership_ttl_secs: i64,
    limit: u32,
) -> Result<PreviewNodeReferences, DbError> {
    static PREVIEW: LazyLock<String> = LazyLock::new(|| {
        let releasable = source_releasable("executions.restoring", "executions.activating");
        let restore_owner = restore_owner("$3");
        let activation_owner = activation_owner();
        let active = active_node_reference("s", "$1");
        let target = target_node_reference("s", "$1");
        let execution = k8s_execution_reference("e", "$2");
        let source_execution = source_execution_query("refs.id", "$2");
        // Bound the union before joining evidence; execution-only IDs must
        // not disappear through an inner join to sandboxes.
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
                    COALESCE((s.active_node_id = $1 OR s.target_node_id = $1) AND {releasable}, FALSE) AS releases_placement,
                    ({source_execution}) AS source_execution_id
               FROM (
                   SELECT id FROM sandboxes s WHERE {active}
                   UNION
                   SELECT id FROM sandboxes s WHERE {target}
                   UNION
                   SELECT sandbox_id FROM sandbox_k8s_executions e WHERE {execution}
                   ORDER BY id LIMIT $4
               ) refs
               LEFT JOIN sandboxes s ON s.id = refs.id
               CROSS JOIN LATERAL (
                   SELECT COUNT(*) AS total,
                          COUNT(*) FILTER (WHERE {execution}) AS here,
                          COUNT(*) FILTER (WHERE e.k8s_node_name <> $2) AS elsewhere,
                          COUNT(*) FILTER (WHERE e.k8s_node_name IS NULL) AS unnamed,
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
        .bind(i64::from(limit) + 1)
        .fetch_all(executor.into_sqlx())
        .await?;
    let overflow = rows.len() > limit as usize;
    rows.truncate(limit as usize);
    Ok(PreviewNodeReferences {
        overflow,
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
                releases_placement: row.releases_placement,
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

/// Retire `execution_id`, the row's source execution, as `forgotten`, the
/// pod-tracking write-off state: the row no longer runs on the node, and its
/// pod dies with the machine. Only that execution, and only while it is
/// active; returns whether it changed. The caller must pass its open
/// transaction.
pub async fn retire_source_execution<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    execution_id: Uuid,
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let retired = sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET active = FALSE,
                state = 'forgotten',
                pod_ip = NULL,
                terminated_at = COALESCE(terminated_at, NOW()),
                updated_at = NOW()
          WHERE id = $2
            AND sandbox_id = $1
            AND active"
    ))
    .bind(sandbox_id)
    .bind(execution_id)
    .execute(tx.into_sqlx())
    .await?
    .rows_affected();
    Ok(retired == 1)
}

/// Ownership predicates over active executions (alias `e`); the preview
/// aggregates them by holder ID, while the release uses EXISTS.
fn restore_owner(ttl_param: &str) -> String {
    format!(
        "e.state IN ('creating', 'created', 'recovering', 'running')
         AND e.updated_at > NOW() - make_interval(secs => {ttl_param})"
    )
}

fn activation_owner() -> &'static str {
    "e.activation_attempt_expires_at > NOW()"
}

/// Boolean SQL fragment over the row aliased `s`: the terminate's release
/// would take it, wherever it is placed. It is `suspended`, a durable
/// snapshot holds its state ([`snapshot_durable_for_source_release`], the v1
/// drain's source-release test), its restore isn't in flight (no active
/// execution younger than `ttl_param` seconds) and its activation isn't
/// either (no active execution whose activation attempt is unexpired). The
/// release's candidate read, its guarded update and the drained tick's count
/// all ask it, so the count never counts a row the release skips.
fn releasable_suspended(ttl_param: &str) -> String {
    let ownership = |predicate: &str| {
        format!(
            "EXISTS (SELECT 1 FROM sandbox_k8s_executions e
                  WHERE e.sandbox_id = s.id AND e.active AND {predicate})"
        )
    };
    source_releasable(
        &ownership(&restore_owner(ttl_param)),
        &ownership(activation_owner()),
    )
}

fn source_releasable(in_flight: &str, activating: &str) -> String {
    let durable = snapshot_durable_for_source_release("s");
    format!(
        "(s.lifecycle = 'suspended'
          AND {durable}
          AND NOT {in_flight}
          AND NOT {activating})"
    )
}

/// Release from `node_id` (Kubernetes name `k8s_node_name`) every row that
/// names it, active or target, that is releasable ([`releasable_suspended`]
/// under `execution_ownership_ttl_secs`): `suspended`, durable, with no
/// restore or activation in flight. Each row is taken under its row lock,
/// the lock a restore claim takes, and re-checked after it; then its node
/// references and placement are cleared and its execution on the node
/// retired. Writes an **operation step** (the release), in the caller's
/// transaction. Returns the released ids, by id. A row it skips keeps naming
/// the node, so the terminate's reference check
/// ([`node_unreferenced`](pplx_space_sandbox_residency::node_unreferenced))
/// refuses the node. The caller must pass its open transaction.
///
/// Only for a node sealed under its drain's generation that reported nothing
/// pending or blocked: the seal refuses every activation on it, so nothing
/// can start on it again,
/// and a released row restores elsewhere. Releasing a row whose drain is
/// later undrained is harmless: its state is durable, and a wake places it
/// anywhere.
pub async fn release_durable_suspended<C>(
    tx: &mut C,
    node_id: NodeId,
    k8s_node_name: Option<&str>,
    execution_ownership_ttl_secs: i64,
) -> Result<Vec<SandboxId>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    /// `$1` = sandbox id, `$2` = node id, `$3` = ownership TTL in seconds.
    /// Run under the row's lock, in a statement after the one that took it,
    /// so it reads what committed before the lock was granted.
    static RELEASE: LazyLock<String> = LazyLock::new(|| {
        let releasable = releasable_suspended("$3");
        sql!(format!(
            "UPDATE sandboxes s
                SET active_node_id = NULL,
                    target_node_id = NULL,
                    placement = 'unplaced',
                    command_ready_pending = FALSE,
                    placement_changed_at = NULL
              WHERE s.id = $1
                AND (s.active_node_id = $2 OR s.target_node_id = $2)
                AND {releasable}"
        ))
    });
    let candidates =
        releasable_suspended_rows_naming(&mut *tx, node_id, execution_ownership_ttl_secs).await?;
    let mut released = Vec::new();
    for sandbox_id in candidates {
        sqlx::query(sql!("SELECT 1 FROM sandboxes WHERE id = $1 FOR UPDATE"))
            .bind(sandbox_id)
            .execute((&mut *tx).into_sqlx())
            .await?;
        static SOURCE: LazyLock<String> =
            LazyLock::new(|| sql!(source_execution_query("$1", "$2")));
        let source: Option<Uuid> = sqlx::query_scalar(sqlx::AssertSqlSafe(SOURCE.as_str()))
            .bind(sandbox_id)
            .bind(k8s_node_name)
            .fetch_optional((&mut *tx).into_sqlx())
            .await?;
        let changed = sqlx::query(sqlx::AssertSqlSafe(RELEASE.as_str()))
            .bind(sandbox_id)
            .bind(node_id)
            .bind(execution_ownership_ttl_secs)
            .execute((&mut *tx).into_sqlx())
            .await?
            .rows_affected();
        if changed == 0 {
            continue;
        }
        if let Some(execution_id) = source {
            retire_source_execution(&mut *tx, sandbox_id, execution_id).await?;
        }
        released.push(sandbox_id);
    }
    Ok(released)
}

/// The rows the drained tick of a v2 drain counts evacuated from
/// `node_id`, by id: the rows naming it, active or target, that the
/// terminate's release would take ([`releasable_suspended`] under
/// `execution_ownership_ttl_secs`), which are also the release's
/// candidates ([`release_durable_suspended`]). A v2 drain never moves a
/// stopped sandbox, so no stopped row is counted. A read: it takes no lock
/// and writes nothing.
pub async fn releasable_suspended_rows_naming(
    executor: impl Executor<'_>,
    node_id: NodeId,
    execution_ownership_ttl_secs: i64,
) -> Result<Vec<SandboxId>, DbError> {
    /// `$1` = node id, `$2` = ownership TTL in seconds.
    static RELEASABLE: LazyLock<String> = LazyLock::new(|| {
        let releasable = releasable_suspended("$2");
        sql!(format!(
            "SELECT s.id
               FROM sandboxes s
              WHERE s.id IN (
                      SELECT id FROM sandboxes WHERE active_node_id = $1
                      UNION
                      SELECT id FROM sandboxes WHERE target_node_id = $1
                    )
                AND {releasable}
              ORDER BY s.id"
        ))
    });
    Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(RELEASABLE.as_str()))
        .bind(node_id)
        .bind(execution_ownership_ttl_secs)
        .fetch_all(executor.into_sqlx())
        .await?)
}

#[cfg(test)]
mod tests;
