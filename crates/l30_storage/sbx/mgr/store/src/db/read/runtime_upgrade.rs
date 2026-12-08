//! One runtime upgrade by identity, its report, and the upgrade fencing a
//! sandbox.

use crate::db::{
    Connection, Result, RuntimeUpgradeAttemptOutcome, RuntimeUpgradeOperationId,
    RuntimeUpgradeRecord, RuntimeUpgradeReport, RuntimeUpgradeRequestIdentity,
};

/// The upgrade row, `None` without one; a row that does not decode fails the
/// read.
pub fn runtime_upgrade(
    conn: &Connection,
    operation_id: RuntimeUpgradeOperationId,
) -> Result<Option<RuntimeUpgradeRecord>> {
    crate::db::runtime_upgrade(conn, operation_id)
}

/// The upgrade of `sandbox_id` still owing the retirement of the checkpoint
/// it superseded: one that fences it, or a verified one.
pub fn unretired_runtime_upgrade(
    conn: &Connection,
    sandbox_id: &str,
) -> Result<Option<RuntimeUpgradeOperationId>> {
    crate::db::unretired_runtime_upgrade(conn, sandbox_id)
}

/// The upgrade of `sandbox_id` that must leave it `stopped` while its boot's
/// execution may yet run it, if one exists: a fencing one, or a verified one
/// whose boot's execution still runs. Other unretired upgrades of the sandbox
/// don't hide it.
pub fn stay_stopped_runtime_upgrade_awaiting_its_stop(
    conn: &Connection,
    sandbox_id: &str,
) -> Result<Option<RuntimeUpgradeOperationId>> {
    crate::db::stay_stopped_runtime_upgrade_awaiting_its_stop(conn, sandbox_id)
}

/// Whether the control plane abandoned `operation_id` on this node.
pub fn runtime_upgrade_abandoned(
    conn: &Connection,
    operation_id: RuntimeUpgradeOperationId,
) -> Result<bool> {
    crate::db::runtime_upgrade_abandoned(conn, operation_id)
}

/// The sandbox the control plane abandoned `operation_id` for on this node,
/// if it did.
pub fn runtime_upgrade_abandoned_sandbox(
    conn: &Connection,
    operation_id: RuntimeUpgradeOperationId,
) -> Result<Option<String>> {
    crate::db::runtime_upgrades::abandoned_runtime_upgrade_sandbox(conn, operation_id)
}

/// The upgrade that refuses other activations of `sandbox_id`, if one does.
pub fn runtime_upgrade_fence(
    conn: &Connection,
    sandbox_id: &str,
) -> Result<Option<RuntimeUpgradeOperationId>> {
    Ok(crate::db::fencing_runtime_upgrade(conn, sandbox_id)?.map(|(operation_id, _)| operation_id))
}

/// Where `operation_id` stands on this node, `None` when the node holds no
/// record of it; see [`RuntimeUpgradeReport`].
pub fn runtime_upgrade_report(
    conn: &Connection,
    operation_id: RuntimeUpgradeOperationId,
) -> Result<Option<RuntimeUpgradeReport>> {
    crate::db::runtime_upgrade_report(conn, operation_id)
}

/// The sandbox `operation_id` upgraded on this node, if it did, whether or not
/// that sandbox's row is still here.
pub fn upgraded_runtime_upgrade_sandbox(
    conn: &Connection,
    operation_id: RuntimeUpgradeOperationId,
) -> Result<Option<String>> {
    crate::db::upgraded_runtime_upgrade_sandbox(conn, operation_id)
}

/// Whether `operation_id` is done with `sandbox_id` on this node, so a retry
/// of it stages nothing; see the store's `runtime_upgrade_settled_for_sandbox`.
pub fn runtime_upgrade_settled_for_sandbox(
    conn: &Connection,
    operation_id: RuntimeUpgradeOperationId,
    sandbox_id: &str,
) -> Result<bool> {
    crate::db::runtime_upgrade_settled_for_sandbox(conn, operation_id, sandbox_id)
}

/// Whether `operation_id`'s recorded outcome was kept from before its
/// sandbox's row was deleted, so it doesn't speak for a copy staged since.
pub fn runtime_upgrade_outcome_detached(
    conn: &Connection,
    operation_id: RuntimeUpgradeOperationId,
) -> Result<bool> {
    crate::db::runtime_upgrade_outcome_detached(conn, operation_id)
}

/// What the operation behind a recorded outcome asked for, `None` without
/// one; see [`RuntimeUpgradeRequestIdentity`].
pub fn recorded_runtime_upgrade_request(
    conn: &Connection,
    operation_id: RuntimeUpgradeOperationId,
) -> Result<Option<RuntimeUpgradeRequestIdentity>> {
    crate::db::recorded_runtime_upgrade_request(conn, operation_id)
}

/// The final outcome of the attempt `attempt_id` under `operation_id` (a
/// rollback, a refusal before the fence, or a refusal after the operation
/// reached its target), whatever later attempts recorded since; `None`
/// without one.
pub fn runtime_upgrade_attempt_outcome(
    conn: &Connection,
    operation_id: RuntimeUpgradeOperationId,
    attempt_id: &str,
) -> Result<Option<RuntimeUpgradeAttemptOutcome>> {
    crate::db::runtime_upgrade_attempt_outcome(conn, operation_id, attempt_id)
}

/// [`runtime_upgrade_attempt_outcome`], with the request the outcome was
/// recorded for, from the same row; see [`RuntimeUpgradeRequestIdentity`].
pub fn runtime_upgrade_attempt_outcome_with_request(
    conn: &Connection,
    operation_id: RuntimeUpgradeOperationId,
    attempt_id: &str,
) -> Result<Option<(RuntimeUpgradeAttemptOutcome, RuntimeUpgradeRequestIdentity)>> {
    crate::db::runtime_upgrade_attempt_outcome_with_request(conn, operation_id, attempt_id)
}

/// What the operation `operation_id` asked for, as its attempts' final
/// outcomes recorded it, one entry per distinct request; empty without one.
/// These outlive the sandbox's row.
pub fn retained_runtime_upgrade_requests(
    conn: &Connection,
    operation_id: RuntimeUpgradeOperationId,
) -> Result<Vec<crate::db::RuntimeUpgradeRequestIdentity>> {
    crate::db::retained_runtime_upgrade_requests(conn, operation_id)
}
