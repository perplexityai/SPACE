//! The system node-group entry on the `space.admin.audit` log stream, and the
//! emitter that writes it.
//!
//! Only that one entry and its emitter live here: the cluster controller's
//! `node_group_labeler` reconciler writes it without any operator to attribute
//! it to. The other emitters on the same stream, the operator entries for
//! node groups, templates, drains and the rest, stay with the admin routes in
//! `crates/l40_api/api/src/routes/admin/audit.rs` because they take api's
//! `User`.

use pplx_space_node_model::NodeGroupId;

/// Machine principal for the `node_group_labeler` reconciler's audit entries.
///
/// The `system:` prefix is the namespace for non-operator actors on this
/// stream: it cannot collide with a `Uuid`-rendered `actor_user_id`, so a
/// consumer can tell an operator write from a reconciler write by inspection.
/// A second reconciler adds its own `system:<name>` constant here rather than
/// reusing this one.
pub const SYSTEM_ACTOR_NODE_GROUP_LABELER: &str = "system:node-group-labeler";

/// Parameters for a node-group audit entry written by a **system actor** — a
/// reconciler, not an operator.
///
/// A system actor exists because one durable `node_groups` write happens
/// before any operator can act: the `node_group_labeler` reconciler bootstraps
/// the singleton default generic group on a cluster that has none, which is
/// what every `NULL` `nodes.node_group_id` resolves to. That write is
/// management state and belongs in the audit trail, but the reconciler has no
/// `User`, and every operator entry type in the admin routes requires one.
///
/// Fabricating a synthetic `User` was the alternative and is worse: this
/// stream exists for attribution, so a made-up user id and email are false
/// attribution in the one place that must not carry any. Instead `actor` is a
/// stable machine principal string (see
/// [`SYSTEM_ACTOR_NODE_GROUP_LABELER`]) and `actor_email` renders empty rather
/// than invented.
///
/// The field *names* deliberately match the admin routes' operator node-group
/// emitter (`record_node_group`) exactly, on the same `space.admin.audit`
/// target and the same `event = "admin_audit"`, so existing consumers pick
/// these entries up with no change — only the `actor_user_id` value shape
/// differs.
pub struct SystemNodeGroupAuditEntry<'a> {
    /// Machine principal, e.g. [`SYSTEM_ACTOR_NODE_GROUP_LABELER`]. A field
    /// rather than a hardcoded constant in the body so a second reconciler
    /// reuses this emitter.
    pub actor: &'a str,
    pub action: &'a str,
    pub node_group_id: NodeGroupId,
    pub node_group_name: Option<&'a str>,
    pub from_state: Option<&'a str>,
    pub to_state: Option<&'a str>,
    pub success: bool,
    pub error: Option<&'a str>,
}

/// Emit a node-group audit entry attributed to a system actor. See
/// [`SystemNodeGroupAuditEntry`] for why this path exists and the admin
/// routes' `record_node_group` for the operator equivalent whose field shape
/// it matches.
pub fn record_node_group_system(entry: SystemNodeGroupAuditEntry<'_>) {
    tracing::info!(
        target: "space.admin.audit",
        event = "admin_audit",
        actor_user_id = entry.actor,
        actor_email = "",
        action = entry.action,
        node_group_id = %entry.node_group_id,
        node_group_name = entry.node_group_name.unwrap_or(""),
        from_state = entry.from_state.unwrap_or(""),
        to_state = entry.to_state.unwrap_or(""),
        success = entry.success,
        error = entry.error.unwrap_or(""),
    );
}
