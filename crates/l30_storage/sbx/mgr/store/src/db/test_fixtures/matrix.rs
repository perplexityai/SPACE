//! `matrix` sweeps: one column, or one row shape, varied across the cases of a
//! table-driven test.
//!
//! A sweep's cases differ in a single value that production reaches through
//! different writer chains, or not at all for the neighbouring cases the sweep
//! puts beside it. Writing the value directly keeps every case on the same
//! seeded row, so a case's outcome follows from the one value it names. Each
//! seed names the writers that reach the value in production.

use rusqlite::params;

use crate::db::{Connection, RawSandboxStatePublicationMetadata};
use crate::state::SandboxState;

/// Every sandbox row is in `state`, a lifecycle the sweep visits.
///
/// Stands in for whichever `update_state_from` edge or named writer reaches
/// `state` from the row's own, or `failed`, which only an older release wrote
/// ([`super::other_release::failed_lifecycle`]); the sweep moves one row
/// through them in turn.
pub fn every_row_state(conn: &Connection, state: &str) {
    conn.execute("UPDATE sandboxes SET state = ?1", [state])
        .unwrap();
}

/// The sandbox row no longer pins a local artifact.
///
/// Stands in for the writers that drop a pin (`drop_stopped_artifact_pin`, the
/// auto-lifecycle Stop of a suspended row); the sweep's case is the pin's
/// absence on an otherwise identical restored row.
pub fn local_artifact_pin_cleared(conn: &Connection, sandbox_id: &str) {
    conn.execute(
        "UPDATE sandboxes SET current_local_artifact_id = NULL,
                         current_local_artifact_kind = NULL, current_local_artifact_origin = NULL
                         WHERE id = ?1",
        params![sandbox_id],
    )
    .unwrap();
}

/// The sandbox's route names `node_id` as its current node.
///
/// Stands in for `update_space_api_route_identity` from an earlier activation
/// on another node; the sweep's case is a prior node's identity on an otherwise
/// identical row.
pub fn route_node_id(conn: &Connection, sandbox_id: &str, node_id: &str) {
    conn.execute(
        "UPDATE sandboxes SET space_api_route_node_id = ?1 WHERE id = ?2",
        params![node_id, sandbox_id],
    )
    .unwrap();
}

/// The sandbox carries no transition receipt.
///
/// Stands in for an activation that clears the receipt as it writes its claim;
/// the sweep's case is the receipt's absence after a rollback that wrote one.
pub fn transition_receipt_cleared(conn: &Connection, sandbox_id: &str) {
    conn.execute("UPDATE sandboxes SET transition_receipt_id = NULL, transition_receipt_kind = NULL, transition_receipt_target_state = NULL, transition_receipt_execution_generation = NULL, transition_receipt_reason_code = NULL, transition_receipt_activation_attempt_id = NULL WHERE id = ?1", [sandbox_id]).unwrap();
}

/// The sandbox's transition receipt is an `activation_completed` one targeting
/// `created`, with no reason.
///
/// Stands in for the activation completion's receipt; the sweep's case is a
/// receipt of the wrong kind where a rollback's would be.
pub fn transition_receipt_of_activation_completed(conn: &Connection, sandbox_id: &str) {
    conn.execute("UPDATE sandboxes SET transition_receipt_kind = 'activation_completed', transition_receipt_target_state = 'created', transition_receipt_reason_code = NULL WHERE id = ?1", [sandbox_id]).unwrap();
}

/// The sandbox's transition receipt targets `suspended`.
///
/// Stands in for a suspend's receipt; the sweep's case is a receipt with the
/// wrong target where a rollback's would be.
pub fn transition_receipt_target_suspended(conn: &Connection, sandbox_id: &str) {
    conn.execute(
        "UPDATE sandboxes SET transition_receipt_target_state = 'suspended' WHERE id = ?1",
        [sandbox_id],
    )
    .unwrap();
}

/// The sandbox's transition receipt is `receipt`, read from the row earlier.
///
/// Stands in for the rollback that wrote the receipt, kept past a later
/// activation that would have cleared it; the sweep's case is a retained
/// historical receipt beside a new owner.
pub fn transition_receipt(
    conn: &Connection,
    sandbox_id: &str,
    receipt: &RawSandboxStatePublicationMetadata,
) {
    conn.execute("UPDATE sandboxes SET transition_receipt_id = ?2, transition_receipt_kind = ?3, transition_receipt_target_state = ?4, transition_receipt_execution_generation = ?5, transition_receipt_reason_code = ?6, transition_receipt_activation_attempt_id = ?7 WHERE id = ?1", params![sandbox_id, receipt.transition_receipt_id, receipt.transition_receipt_kind, receipt.transition_receipt_target_state, receipt.transition_receipt_execution_generation, receipt.transition_receipt_reason_code, receipt.transition_receipt_activation_attempt_id]).unwrap();
}

/// The sandbox row is back in `state` with no cleanup completion while its
/// activation's cleanup episode stays open: a dormant row under a conflicting
/// episode.
///
/// Stands in for an activation rollback that left the episode open; the sweep's
/// case is the episode alone, on a row that otherwise looks idle.
pub fn dormant_row_under_episode(conn: &Connection, sandbox_id: &str, state: SandboxState) {
    conn.execute("UPDATE sandboxes SET state = ?2, cleanup_completion = NULL, cleanup_keep_filesystem = NULL WHERE id = ?1", params![sandbox_id, state.as_str()]).unwrap();
}

/// A Stop disk artifact of the sandbox at `/cache/artifact`, created at
/// `created_at` and marked `capture_time_comparable` or not.
///
/// Stands in for the Stop's publication (`publish_stopped_artifact`), which
/// stamps `created_at` with the clock and always marks the time comparable.
/// The sweep's cases put the capture at and after the row's state change,
/// unreadable, and unmarked as an older node recorded it.
pub fn stop_artifact_row(
    conn: &Connection,
    sandbox_id: &str,
    local_artifact_id: &str,
    created_at: &str,
    capture_time_comparable: i64,
) {
    conn.execute(
        "INSERT INTO local_artifacts (
                     local_artifact_id, sandbox_id, artifact_kind, artifact_origin,
                     local_path, created_at, capture_time_comparable
                 ) VALUES (?1, ?2, 'disk', 'stop', '/cache/artifact', ?3, ?4)",
        params![
            local_artifact_id,
            sandbox_id,
            created_at,
            capture_time_comparable
        ],
    )
    .unwrap();
}

/// [`stop_artifact_row`] at `/cache/pre-rollback`, created at second
/// 1700000060: the capture a rollback's rewritten rootfs no longer matches.
pub fn pre_rollback_stop_artifact_row(
    conn: &Connection,
    sandbox_id: &str,
    local_artifact_id: &str,
    capture_time_comparable: i64,
) {
    conn.execute(
        "INSERT INTO local_artifacts (
                     local_artifact_id, sandbox_id, artifact_kind, artifact_origin,
                     local_path, created_at, capture_time_comparable
                 ) VALUES (?1, ?2, 'disk', 'stop', '/cache/pre-rollback', '1700000060', ?3)",
        params![local_artifact_id, sandbox_id, capture_time_comparable],
    )
    .unwrap();
}

/// The sandbox pins `local_artifact_id` as a Stop disk artifact, registered or
/// not.
///
/// Stands in for the Stop's publication pin, which the sweep's cases need over
/// a registry row they wrote themselves ([`stop_artifact_row`]) or over none.
pub fn stop_pin(conn: &Connection, sandbox_id: &str, local_artifact_id: &str) {
    conn.execute(
        "UPDATE sandboxes
                    SET current_local_artifact_id = ?1,
                        current_local_artifact_kind = 'disk',
                        current_local_artifact_origin = 'stop'
                  WHERE id = ?2",
        params![local_artifact_id, sandbox_id],
    )
    .unwrap();
}

/// The sandbox's cleanup episode keeps its route attempt but not the
/// operation attempt a split wake joined it with: the comparison case of a
/// sweep in which the join held the operation attempt only in request memory.
///
/// `bind_activation_operation` writes the operation attempt durably before a
/// Wake waiter can disappear, so a join that ran leaves it persisted; the
/// sweep's other cases keep the attempt the join wrote.
pub fn episode_without_persisted_operation_attempt(conn: &Connection, sandbox_id: &str) {
    conn.execute("UPDATE sandbox_cleanup_episodes SET operation_activation_attempt_id = NULL WHERE sandbox_id = ?1", [sandbox_id]).unwrap();
}
