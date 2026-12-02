//! What a v2 drain's terminate reads and writes of the sandbox rows
//! and executions that still name its node.
//!
//! A node is terminated, and its row deleted, only once nothing names it
//! ([`node_references`],
//! [`node_unreferenced`](pplx_space_sandbox_residency::node_unreferenced)): no
//! non-terminal row's `active_node_id` or `target_node_id`, and no active
//! execution on its Kubernetes name. A refused check names what holds the
//! node.
//!
//! Before that check, while the node is still unfenced and its fresh report
//! is clean, the drain's pin repair ([`pin_repair`]) releases the
//! `suspended` rows that still name the sealed node once a user wake would
//! restore each of them elsewhere, from the catalog, exactly as it would on
//! the node, and retires their executions on it: the only sandbox-row writes
//! a v2 drain's controller makes. Rows suspended before the drain, which the
//! node never evacuates, are among them. A released suspended row keeps its
//! lifecycle, is placed nowhere, and its next wake restores it on any node.
//! A v2 drain never moves a stopped sandbox: nothing here writes a stopped
//! row, and one that still names the node holds it.
//!
//! While the node drains, and on the terminating tick's fresh answer the
//! fence follows, [`evacuation_verdict`] answers whether each sandbox the
//! sealed node reports finished still needs it, for the whole report in one
//! read.

use pplx_space_accounts::NodeId;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;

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
pub(crate) const NODE_REFERENCES: &str = sql!(
    "(SELECT 'active', id FROM sandboxes
           WHERE active_node_id = $1
             AND lifecycle NOT IN ('failed', 'deleted')
           ORDER BY id
           LIMIT $3)
         UNION ALL
         (SELECT 'target', id FROM sandboxes
           WHERE target_node_id = $1
             AND lifecycle NOT IN ('failed', 'deleted')
           ORDER BY id
           LIMIT $3)
         UNION ALL
         (SELECT 'execution', sandbox_id FROM sandbox_k8s_executions
           WHERE active
             AND k8s_node_name = $2
           ORDER BY sandbox_id
           LIMIT $3)"
);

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
    let rows: Vec<(String, SandboxId)> = sqlx::query_as(NODE_REFERENCES)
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

/// Boolean SQL fragment over the row aliased `s`: a restore of it may be in
/// flight: an active execution in `creating`, `created`, `recovering` or
/// `running` updated within `ttl_param` seconds, the window a restore's
/// execution owns the row for.
fn restore_in_flight(ttl_param: &str) -> String {
    format!(
        "EXISTS (
             SELECT 1
               FROM sandbox_k8s_executions e
              WHERE e.sandbox_id = s.id
                AND e.active
                AND e.state IN ('creating', 'created', 'recovering', 'running')
                AND e.updated_at > NOW() - make_interval(secs => {ttl_param})
         )"
    )
}

/// Boolean SQL fragment over the row aliased `s`: an activation of it is in
/// flight: an active execution whose activation attempt hasn't expired.
fn activation_in_flight() -> &'static str {
    "EXISTS (
         SELECT 1
           FROM sandbox_k8s_executions e
          WHERE e.sandbox_id = s.id
            AND e.active
            AND e.activation_attempt_expires_at > NOW()
     )"
}

#[cfg(test)]
mod tests;
