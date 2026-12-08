//! Postgres-side helpers that back the `/admin/v1/node-groups` admin
//! endpoints.
//!
//! Handlers in [`super::node_groups`] stay focused on HTTP, auth, invariant
//! orchestration, and audit logging. Multi-step guarded writes (assign-org,
//! set-default, template-policy, compat, delete) lock the group row
//! `FOR UPDATE` (`pplx-space-node-group-store`'s `groups::lock_node_group`)
//! for the validate + write window and run their residue checks inside the
//! same transaction, so two operators cannot race a guard or the
//! singleton-default move.
//!
//! This module keeps the pool-bound group reads ([`AdminNodeGroupStore`]),
//! the constraint-name mapping, the scope-count invariant
//! ([`NodeGroupScopeCounts`]), and the helpers that do more than forward to
//! one store verb: id generation on insert, the scope and occupancy counts'
//! mappings, and the writes that clear the allowlist or the incumbent default
//! in the same transaction. Handlers call the single-statement verbs directly:
//! the invariant, default-row and group-row locks and the delete
//! (`pplx-space-node-group-store`), the template `FOR SHARE` read
//! (`pplx-space-template-store`'s `templates::share_lock_visibilities`), the
//! stranded cached-template count
//! (`pplx-space-node-template-inventory-store`) and the organization check
//! (`pplx-space-accounts-store`). This module keeps no statements of its own;
//! each helper runs on the pool or transaction it is given.

use pplx_space_accounts::OrgId;

use std::collections::HashMap;
use std::time::Duration;

use pplx_space_node_model::NodeGroupId;
use pplx_space_node_model::{NodeGroupName, NodeGroupTemplatePolicy};
use pplx_space_postgres_pool::{Db, DbError, Executor, Tx};

use super::node_store::SandboxOccupancy;

pub(super) use pplx_space_node_group_store::groups::NodeGroupRow;

/// Pool-bound repository for node-group reads. Guarded writes that need a
/// `FOR UPDATE` lock live as free functions below, since a `Tx`
/// cannot be held inside `&self`.
#[derive(Clone)]
pub(super) struct AdminNodeGroupStore {
    db: Db,
}

impl AdminNodeGroupStore {
    pub(super) fn new(db: impl Into<Db>) -> Self {
        Self { db: db.into() }
    }

    pub(super) async fn fetch(
        &self,
        node_group_id: NodeGroupId,
    ) -> Result<Option<NodeGroupRow>, DbError> {
        pplx_space_node_group_store::groups::node_group(&self.db, node_group_id).await
    }

    pub(super) async fn list(&self) -> Result<Vec<NodeGroupRow>, DbError> {
        pplx_space_node_group_store::groups::node_groups(&self.db).await
    }

    /// Allowlist template names per group in one round trip. Groups with no
    /// compat rows do not appear in the returned map.
    pub(super) async fn compat_templates_for(
        &self,
        node_group_ids: &[NodeGroupId],
    ) -> Result<HashMap<NodeGroupId, Vec<String>>, DbError> {
        if node_group_ids.is_empty() {
            return Ok(HashMap::new());
        }
        let rows = pplx_space_node_group_store::compat_templates(&self.db, node_group_ids).await?;
        let mut map: HashMap<NodeGroupId, Vec<String>> = HashMap::new();
        for row in rows {
            map.entry(row.node_group_id)
                .or_default()
                .push(row.template_name);
        }
        Ok(map)
    }
}

/// Returns the violated constraint name for a database error, so handlers
/// can map known unique/check violations onto friendly conflict responses
/// instead of a blanket 500.
pub(super) fn violated_constraint(err: &DbError) -> Option<String> {
    err.constraint().map(str::to_string)
}

/// Counts of generic (`org_id IS NULL`) and org-dedicated (`org_id IS NOT NULL`)
/// rows in `node_groups`, read inside a transaction holding
/// [`pplx_space_node_group_store::locks::lock_generic_group_invariant`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct NodeGroupScopeCounts {
    pub generic: usize,
    pub dedicated: usize,
}

impl NodeGroupScopeCounts {
    /// Cluster write-side invariant: dedicated node groups must never coexist
    /// with zero generic node groups (`NOT (dedicated > 0 && generic == 0)`).
    /// Zero total groups (`generic == 0 && dedicated == 0`) remains valid for
    /// initial bootstrap and full cluster teardown.
    pub(super) const fn preserves_generic_group_invariant(self) -> bool {
        !(self.dedicated > 0 && self.generic == 0)
    }

    pub(super) const fn allows_creating_dedicated(self) -> bool {
        Self {
            generic: self.generic,
            dedicated: self.dedicated.saturating_add(1),
        }
        .preserves_generic_group_invariant()
    }

    pub(super) const fn allows_dedicating_generic(self) -> bool {
        let Some(remaining_generic) = self.generic.checked_sub(1) else {
            return false;
        };
        Self {
            generic: remaining_generic,
            dedicated: self.dedicated.saturating_add(1),
        }
        .preserves_generic_group_invariant()
    }

    pub(super) const fn allows_deleting_generic(self) -> bool {
        let Some(remaining_generic) = self.generic.checked_sub(1) else {
            return false;
        };
        Self {
            generic: remaining_generic,
            dedicated: self.dedicated,
        }
        .preserves_generic_group_invariant()
    }
}

/// Maximum wait on [`pplx_space_node_group_store::locks::lock_generic_group_invariant`]
/// when the session has no shorter `lock_timeout` configured, so contended
/// admin mutations fail fast with `55P03` (`503 Service Unavailable`) instead
/// of holding pooled connections until `statement_timeout`.
const INVARIANT_LOCK_TIMEOUT: Duration = Duration::from_secs(2);

/// Acquire [`pplx_space_node_group_store::locks::lock_generic_group_invariant`]
/// under [`INVARIANT_LOCK_TIMEOUT`] (never raising a shorter session
/// `lock_timeout`), then restore the transaction's previous `lock_timeout`.
pub(super) async fn acquire_generic_group_invariant_lock(tx: &mut Tx<'_>) -> Result<(), DbError> {
    acquire_generic_group_invariant_lock_bounded(tx, INVARIANT_LOCK_TIMEOUT).await
}

pub(super) async fn acquire_generic_group_invariant_lock_bounded(
    tx: &mut Tx<'_>,
    timeout: Duration,
) -> Result<(), DbError> {
    let saved = tx.lower_local_lock_timeout(timeout).await?;
    pplx_space_node_group_store::locks::lock_generic_group_invariant(&mut *tx).await?;
    tx.restore_local_lock_timeout(saved).await
}

/// Count generic (`org_id IS NULL`) and org-dedicated (`org_id IS NOT NULL`)
/// groups inside an open transaction that already holds
/// [`pplx_space_node_group_store::locks::lock_generic_group_invariant`].
pub(super) async fn scope_counts_in_tx(tx: &mut Tx<'_>) -> Result<NodeGroupScopeCounts, DbError> {
    let (generic, dedicated) =
        pplx_space_node_group_store::node_group_scope_counts(&mut *tx).await?;
    Ok(NodeGroupScopeCounts {
        generic: usize::try_from(generic).unwrap_or(0),
        dedicated: usize::try_from(dedicated).unwrap_or(0),
    })
}

/// Insert a new group on `executor` (a pooled connection or an open
/// transaction). The id is an application-generated UUIDv7; all cross-field
/// invariants (policy requires org, default must be generic) are pre-validated
/// by the handler, so a CHECK violation here is a bug — only the unique
/// violations (name, singleton default) are expected runtime conflicts.
pub(super) async fn insert_node_group(
    executor: impl Executor<'_>,
    name: &NodeGroupName,
    org_id: Option<OrgId>,
    template_policy: NodeGroupTemplatePolicy,
    is_default: bool,
) -> Result<NodeGroupId, DbError> {
    let id = NodeGroupId::new();
    pplx_space_node_group_store::insert_node_group(
        executor,
        pplx_space_node_group_store::NewNodeGroup {
            id,
            name,
            org_id,
            template_policy,
            is_default,
        },
    )
    .await?;
    Ok(id)
}

/// In-transaction sandbox occupancy across every node currently mirrored
/// into this group: live placements plus suspended sandboxes whose only
/// snapshot is still pinned to a group node's local disk (same shared
/// durability predicate as the node-drain guards). Used as the residue guard
/// for `:assign-org` — reassigning a group out from under live or pinned
/// sandboxes would violate the isolation guarantees the group encodes.
///
/// The `active` bucket also counts in-flight `suspending` / non-evacuation
/// `restoring` sandboxes pinned to a group node via `target_node_id` (their
/// `active_node_id` is cleared while the restore/suspend runs), mirroring the
/// node-drain blocker so a restore in progress on a group node still blocks
/// reassignment. The `OR {inflight_from_group}` arm mirrors the per-node
/// `:terminate` guard: a suspend-snapshot upload still in flight *from* a
/// group node counts as group residue even when the sandbox's
/// `target_node_id` has drifted off-group — that node still holds the only
/// copy.
pub(super) async fn group_occupancy_in_tx(
    tx: &mut Tx<'_>,
    node_group_id: NodeGroupId,
) -> Result<SandboxOccupancy, DbError> {
    // Shares the lifecycle scope but deliberately *not* the census discount its
    // node-level sibling now applies: nothing drives group teardown
    // automatically the way `space-rollout-mng.py` drives `:terminate`, so the
    // phantom-refusal wedge does not arise here, and counting every row stays
    // the conservative reading for an operator-initiated teardown.
    let counts =
        pplx_space_sandbox_store::admin_occupancy::group_occupancy(&mut *tx, node_group_id).await?;
    Ok(SandboxOccupancy {
        active: counts.active,
        local_snapshots: counts.local_snapshots,
    })
}

/// Apply an org assignment/release. When `reset_policy` is set (any org
/// change on a `restricted` group), the policy snaps back to `default` and
/// the allowlist is cleared in the same transaction — a restricted allowlist
/// curated for one org is meaningless (and partly illegal) under another org
/// or under generic, and leaving it behind would silently resurrect if the
/// group were later restricted again.
pub(super) async fn update_group_org_in_tx(
    tx: &mut Tx<'_>,
    node_group_id: NodeGroupId,
    new_org_id: Option<OrgId>,
    reset_policy: bool,
) -> Result<(), DbError> {
    if reset_policy {
        pplx_space_node_group_store::clear_template_compat(&mut *tx, node_group_id).await?;
    }
    pplx_space_node_group_store::update_node_group_org(
        &mut *tx,
        node_group_id,
        new_org_id,
        reset_policy,
    )
    .await
}

/// Move the singleton default flag onto `node_group_id`. The caller has
/// already locked the incumbent (via
/// [`pplx_space_node_group_store::locks::lock_default_node_group`])
/// and the target, and validated the target is generic.
pub(super) async fn move_default_in_tx(
    tx: &mut Tx<'_>,
    node_group_id: NodeGroupId,
) -> Result<(), DbError> {
    pplx_space_node_group_store::clear_default_node_group(&mut *tx).await?;
    pplx_space_node_group_store::set_default_node_group(&mut *tx, node_group_id).await
}

/// Set the template policy. Moving to `default` clears the allowlist in the
/// same transaction: the rows would be dead configuration that silently
/// resurrects on a later flip back to `restricted`.
pub(super) async fn set_template_policy_in_tx(
    tx: &mut Tx<'_>,
    node_group_id: NodeGroupId,
    policy: NodeGroupTemplatePolicy,
) -> Result<(), DbError> {
    if matches!(policy, NodeGroupTemplatePolicy::Default) {
        pplx_space_node_group_store::clear_template_compat(&mut *tx, node_group_id).await?;
    }
    pplx_space_node_group_store::set_node_group_template_policy(&mut *tx, node_group_id, policy)
        .await
}

/// Replace the group's allowlist with `names` (full-set PUT semantics).
pub(super) async fn replace_compat_in_tx(
    tx: &mut Tx<'_>,
    node_group_id: NodeGroupId,
    names: &[String],
) -> Result<(), DbError> {
    pplx_space_node_group_store::clear_template_compat(&mut *tx, node_group_id).await?;
    if names.is_empty() {
        return Ok(());
    }
    pplx_space_node_group_store::insert_template_compat(&mut *tx, node_group_id, names).await
}

/// Postgres-backed regression tests for the node-group store: the schema
/// invariants the handlers map onto friendly conflicts (unique name,
/// singleton default, the generic/restricted CHECKs) and the guarded-write
/// helpers and store verbs the handlers call (residue counts,
/// restricted-release reset, default move).
#[cfg(test)]
pub(super) mod tests;
