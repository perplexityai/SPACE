//! Values no release writes: shapes the store's writers never leave, kept
//! because a reader has an arm for them (a refusal, a decode failure, a
//! fallback or a report) that the test covers.
//!
//! Every writer binds a typed value and every pair of writes keeps the rows
//! it relates together, so a test reaches those arms only by writing the
//! corrupt value, or removing the related row, itself. Each seed names the
//! writes that never leave the shape.

use rusqlite::params;

use crate::db::Connection;

/// The artifact's registry row is gone while a pin may still name it.
///
/// The snapshot GC does not leave this row: its checkout refuses a pinned
/// artifact in the IMMEDIATE transaction that marks the row `deleting`, and
/// it holds the sandbox's write gate and staging lock through the row delete.
/// Eviction reads the shape as `LocalEvidence::PinnedRowMissing` and never
/// evicts it.
///
/// No current pair of writes leaves this shape; it is seeded for the readers
/// that refuse it.
pub fn artifact_row_gone(conn: &Connection, local_artifact_id: &str) {
    conn.execute(
        "DELETE FROM local_artifacts WHERE local_artifact_id = ?1",
        params![local_artifact_id],
    )
    .unwrap();
}

/// [`artifact_row_gone`] for every artifact row of the sandbox.
pub fn artifact_rows_of_sandbox_gone(conn: &Connection, sandbox_id: &str) {
    conn.execute(
        "DELETE FROM local_artifacts WHERE sandbox_id = ?1",
        [sandbox_id],
    )
    .unwrap();
}

/// The sandbox's suspend predecessor names an artifact whose registry row is
/// gone.
///
/// A re-suspend moves the current pin into `suspend_predecessor_artifact_id`
/// (`begin_suspend`), and the snapshot GC counts the predecessor as a pin
/// (`artifact_is_pinned`), so it does not drop that row either.
///
/// No current pair of writes leaves this shape; it is seeded for the readers
/// that refuse it.
pub fn predecessor_without_artifact_row(
    conn: &Connection,
    sandbox_id: &str,
    local_artifact_id: &str,
) {
    conn.execute(
        "UPDATE sandboxes SET suspend_predecessor_artifact_id = ?1 WHERE id = ?2",
        params![local_artifact_id, sandbox_id],
    )
    .unwrap();
}

/// The sandbox pins a full suspend capture, `local_artifact_id`, that has no
/// registry row.
///
/// A suspend's completion pins the capture it registered
/// (`complete_row_intent_cleanup(MarkSuspended)`), and the snapshot GC
/// refuses a pinned artifact, as [`artifact_row_gone`] describes. The row is
/// written with the pin and without the registry row.
///
/// No current pair of writes leaves this shape; it is seeded for the readers
/// that refuse it.
pub fn full_suspend_pin_without_artifact_row(
    conn: &Connection,
    sandbox_id: &str,
    local_artifact_id: &str,
) {
    conn.execute(
        "UPDATE sandboxes
                SET current_local_artifact_id = ?1,
                    current_local_artifact_kind = 'full',
                    current_local_artifact_origin = 'suspend'
              WHERE id = ?2",
        params![local_artifact_id, sandbox_id],
    )
    .unwrap();
}

/// A registered, ready Stop disk artifact of a sandbox that has no row.
///
/// Every sandbox delete drops the sandbox's artifact rows in its own
/// transaction (`delete_sandbox_child_rows`), and a Stop publication that
/// finds no sandbox row returns before it commits, so its insert rolls back:
/// neither order of the two leaves this row.
///
/// No current pair of writes leaves this shape; it is seeded for the readers
/// that refuse it.
pub fn artifact_row_without_sandbox(conn: &Connection, sandbox_id: &str, local_artifact_id: &str) {
    conn.execute(
        "INSERT INTO local_artifacts (
             local_artifact_id, sandbox_id, artifact_kind, artifact_origin,
             snapshot_name, local_path, created_at, backup_completed_at, state
         ) VALUES (?1, ?2, 'disk', 'stop', NULL, '/tmp/artifact', '0', NULL, 'ready')",
        params![local_artifact_id, sandbox_id],
    )
    .unwrap();
}

/// The quarantined sandbox has lost its `sandbox_quarantine_state` row.
///
/// Every quarantine writer inserts the state row with the lifecycle it
/// writes, and each writer that deletes it, in the same transaction, moves
/// the row out of its quarantine or deletes the sandbox row.
pub fn quarantine_state_gone(conn: &Connection, sandbox_id: &str) {
    conn.execute(
        "DELETE FROM sandbox_quarantine_state WHERE sandbox_id = ?1",
        [sandbox_id],
    )
    .unwrap();
}

/// The artifact's `last_touched_at` is `invalid`, not a timestamp.
///
/// Every `last_touched_at` writer binds `now()`.
pub fn artifact_touched_at_not_a_timestamp(conn: &Connection, local_artifact_id: &str) {
    conn.execute(
        "UPDATE local_artifacts SET last_touched_at = 'invalid' WHERE local_artifact_id = ?1",
        [local_artifact_id],
    )
    .unwrap();
}

/// The artifact's `local_path` is the blob `X'00'`, not text.
///
/// Every writer binds the path as a string.
pub fn artifact_path_not_text(conn: &Connection, local_artifact_id: &str) {
    conn.execute(
        "UPDATE local_artifacts SET local_path = X'00' WHERE local_artifact_id = ?1",
        [local_artifact_id],
    )
    .unwrap();
}

/// The row `sbx-corrupt`'s auto-lifecycle state is `not json`.
///
/// Every writer serializes a typed state, and the column's default is `'{}'`.
pub fn sbx_corrupt_auto_lifecycle_state_not_json(conn: &Connection) {
    conn.execute(
        "UPDATE sandboxes SET auto_lifecycle_state_json = 'not json' \
         WHERE id = 'sbx-corrupt'",
        [],
    )
    .unwrap();
}

/// The sandbox's process-env document is `invalid`, not JSON.
///
/// Every writer serializes a map of strings.
pub fn process_env_not_json(conn: &Connection, sandbox_id: &str) {
    conn.execute(
        "UPDATE sandboxes SET process_env_json = 'invalid' WHERE id = ?1",
        [sandbox_id],
    )
    .unwrap();
}

/// The sandbox's owner is the empty string, which no owner decodes from.
///
/// Every writer binds a parsed `SandboxOwner`, which is never empty.
pub fn empty_owner(conn: &Connection, sandbox_id: &str) {
    conn.execute("UPDATE sandboxes SET user = '' WHERE id = ?1", [sandbox_id])
        .unwrap();
}

/// The sandbox's owner is the blob `X'00'`, not text.
///
/// Every writer binds a parsed `SandboxOwner` as a string.
pub fn owner_not_text(conn: &Connection, sandbox_id: &str) {
    conn.execute(
        "UPDATE sandboxes SET user = X'00' WHERE id = ?1",
        [sandbox_id],
    )
    .unwrap();
}

/// The sandbox's `updated_at` is `not-a-timestamp`.
///
/// Every current writer stamps epoch seconds, and older releases stored
/// SQLite UTC text ([`super::other_release::SQLITE_UTC_UPDATED_AT`]); neither
/// is this value.
pub fn updated_at_not_a_timestamp(conn: &Connection, sandbox_id: &str) {
    conn.execute(
        "UPDATE sandboxes SET updated_at = 'not-a-timestamp' WHERE id = ?1",
        params![sandbox_id],
    )
    .unwrap();
}

/// The sandbox's `state_changed_at` is `not-a-timestamp`.
///
/// Every state writer stamps a timestamp; none writes this text.
pub fn state_changed_at_not_a_timestamp(conn: &Connection, sandbox_id: &str) {
    conn.execute(
        "UPDATE sandboxes SET state_changed_at = ?1 WHERE id = ?2",
        params!["not-a-timestamp", sandbox_id],
    )
    .unwrap();
}

/// The sandbox's last observed route generation, 17, names a substrate no
/// release writes, `future-substrate`.
///
/// A trigger copies the column from the route identity's substrate, which
/// every writer binds from a substrate this build knows, and a newer release
/// must not write a value an older release can't read (`db/README.md`,
/// Limits).
pub fn route_generation_substrate_unknown(conn: &Connection, sandbox_id: &str) {
    conn.execute(
        "UPDATE sandboxes
                    SET last_observed_route_generation = 17,
                        last_observed_execution_generation = 17,
                        last_observed_route_generation_substrate_kind = 'future-substrate'
                  WHERE id = ?1",
        [sandbox_id],
    )
    .unwrap();
}

/// The cleanup episode was entered from `state_from_newer_worker`, which no
/// lifecycle decodes from. Returns the rows changed.
///
/// Every episode writer writes a lifecycle this build knows, and a newer
/// release must not write a state an older release can't read
/// (`db/README.md`, Limits).
pub fn episode_entered_from_unknown_state(
    conn: &Connection,
    sandbox_id: &str,
    cleanup_id: &str,
) -> usize {
    conn.execute(
        "UPDATE sandbox_cleanup_episodes SET entered_from_state = 'state_from_newer_worker'
                  WHERE sandbox_id = ?1 AND cleanup_id = ?2",
        params![sandbox_id, cleanup_id],
    )
    .unwrap()
}

/// The sandbox's process-env document has a value that is not a string, so
/// the row no longer decodes whole.
///
/// Every writer serializes a map of strings, and a newer release must not
/// write a document an older release can't read (`db/README.md`, Limits).
pub fn process_env_values_not_strings(conn: &Connection, sandbox_id: &str) {
    conn.execute(
        r#"UPDATE sandboxes SET process_env_json = '{"API_KEY":{"secret_ref":"credential-1"}}' WHERE id = ?1"#,
        [sandbox_id],
    )
    .unwrap();
}

/// The sandbox's network policy override is `document`, which no release
/// writes, so it reads as the corrupt fallback.
///
/// Every writer serializes a policy version this build knows, and a newer
/// release must not write a document an older release can't read
/// (`db/README.md`, Limits).
pub fn network_policy_override_undecodable(conn: &Connection, sandbox_id: &str, document: &str) {
    conn.execute(
        "UPDATE sandboxes SET network_policy_override_json = ?1 WHERE id = ?2",
        params![document, sandbox_id],
    )
    .unwrap();
}
