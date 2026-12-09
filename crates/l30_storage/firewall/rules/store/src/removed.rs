//! Which targets' nodes are removed: gone for good, so a pending target on one
//! is never leased, holds no slot and doesn't hold completion.
//!
//! A node is removed when its `nodes` row is deleted, or when a v2 drain has
//! fenced its instance for termination: `drain_status->>'terminate_instance'`
//! isn't NULL, as the drain's `FENCE` and `StoredV2Status::fenced` read it, so
//! a key holding JSON null isn't a fence. Neither comes back as the same
//! machine: a fenced drain can't be undrained or returned to `drained`, and
//! the fence is cleared only by letting the row go once EC2 lists the
//! instance terminated, or by a registration from another instance, whose
//! node-ctl fetches at start. Only the v2 drain's `aws` terminator fences.
//!
//! The fence alone decides: only a v2 drain writes `drain_status`, it fences
//! only in `terminating`, and every write that ends the v2 drain or leaves
//! `terminating` either clears `drain_status` with the engine or refuses a
//! fenced row. So no `drain_engine` or `drain_phase` test is added, which no
//! reachable row could tell apart.
//!
//! Every other node can return to service and serve launches against what
//! its node-manager last accepted, so it isn't removed: a `draining` or
//! `drained` one, a `terminating` one a v2 drain hasn't fenced, which an
//! undrain or a refused check returns, and a v1 `terminating` one, which goes
//! back to `drained` when a sandbox attaches. A v1 drain, or the `kube-delete`
//! or `noop` terminator, never fences, so its node holds until its row is
//! deleted. A fenced row its drain lets go keeps its registration and is no
//! longer removed: its target holds as an offline one's does.
//!
//! No node with a drain phase becomes a new canary ([`NEW_CANARY_NODE`]): an
//! issued canary pins the rollout, and one whose node leaves would hold it
//! until the node returns or an abort.

/// SQL predicate: the node `node` (an SQL expression for its ID) is removed.
/// Every statement that judges removal uses it, or [`unfenced`] on a `nodes`
/// row it already reads, with its own alias, so none can disagree.
pub(crate) fn removed(node: &str) -> String {
    let unfenced = unfenced("rn");
    format!(
        "NOT EXISTS (
             SELECT 1
             FROM nodes rn
             WHERE rn.id = {node}
               AND {unfenced})"
    )
}

/// SQL predicate over the `nodes` row aliased `row`: no v2 drain has fenced
/// its instance, so the node it registers isn't removed.
pub(crate) fn unfenced(row: &str) -> String {
    format!("({row}.drain_status->>'terminate_instance') IS NULL")
}

/// SQL predicate over a `nodes` row aliased `n`: it may become a new canary.
pub(crate) const NEW_CANARY_NODE: &str = "n.drain_phase IS NULL";
