//! Reason (b), a crash or race between production writes: rows that two
//! writers leave when the process dies, or another writer lands, between them.
//!
//! Each writer commits its own statement, so the state between two of them is
//! durable, but no production path stops after the first: a test reaches it
//! by writing the second writer's absence, or the interloper's effect,
//! itself, or, where the writes before the gap are verbs
//! ([`created_with_armed_create_cleanup`]), by running only those. Each seed
//! names the writes on either side of the gap.

use pplx_space_sandbox_model::SandboxCleanupEpisodeId;
use rusqlite::params;

use crate::db::{
    CleanupCompletion, CleanupEpisodeSpec, Connection, InsertSandboxParams, StateWriteOutcome,
    edges, insert_sandbox_with_cleanup_episode_and_route_evidence, update_state_from,
};
use crate::state::SandboxState;

/// Create committed `created`, then died before `complete_create` retired the
/// episode. Returns the armed `delete_row` episode.
///
/// Runs create's insert, which arms a `delete_row` episode
/// (`insert_sandbox_with_cleanup_episode_and_route_evidence`), and its
/// `created` commit (`update_state_from(CREATE_COMPLETE)`), and stops
/// before create's later `complete_create`, which retires the episode.
pub fn created_with_armed_create_cleanup(
    conn: &Connection,
    params: InsertSandboxParams<'_>,
) -> SandboxCleanupEpisodeId {
    let id = params.id.to_string();
    let episode = SandboxCleanupEpisodeId::new();
    insert_sandbox_with_cleanup_episode_and_route_evidence(
        conn,
        params,
        CleanupEpisodeSpec {
            id: episode,
            completion: CleanupCompletion::DeleteRow,
            keep_filesystem: false,
            entered_from_state: None,
            activation_state: SandboxState::Creating,
            execution_generation: None,
            activation_attempt_id: None,
        },
        None,
        None,
        None,
        false,
    )
    .unwrap();
    let outcome = update_state_from(conn, &id, &edges::CREATE_COMPLETE).unwrap();
    assert!(
        matches!(outcome, StateWriteOutcome::Applied { .. }),
        "create commits `created`: {outcome:?}"
    );
    episode
}

/// Another writer moved the sandbox to `state` after the caller read the row
/// and before its claim or commit.
///
/// Stands in for the interleaving writer, whichever edge it took. The guards
/// under test compare the stored lifecycle, not the edge that wrote it, and the
/// test runs the interleaving between two of the caller's own calls, where an
/// edge from the row's current state may not reach `state` at all.
pub fn lifecycle_moved_under_caller(conn: &Connection, sandbox_id: &str, state: SandboxState) {
    conn.execute(
        "UPDATE sandboxes SET state = ?2 WHERE id = ?1",
        params![sandbox_id, state.as_str()],
    )
    .unwrap();
}

/// Another suspend re-staged the sandbox's capture, `local_artifact_id`, after
/// the caller read the row and before its claim.
///
/// Stands in for the re-staging write that moves the pin, interleaved as
/// [`lifecycle_moved_under_caller`] is.
pub fn pin_moved_under_caller(conn: &Connection, sandbox_id: &str, local_artifact_id: &str) {
    conn.execute(
        "UPDATE sandboxes SET current_local_artifact_id = ?1 WHERE id = ?2",
        params![local_artifact_id, sandbox_id],
    )
    .unwrap();
}

/// Another writer touched the sandbox row after the caller read it, stamping
/// `updated_at` later than the caller saw.
///
/// Stands in for any `sandboxes` writer that lands between the caller's read
/// and its claim, interleaved as [`lifecycle_moved_under_caller`] is. The
/// stamp is written directly: a write in the same second keeps the value.
pub fn row_touched_under_caller(conn: &Connection, sandbox_id: &str, updated_at: &str) {
    conn.execute(
        "UPDATE sandboxes SET updated_at = ?1 WHERE id = ?2",
        params![updated_at, sandbox_id],
    )
    .unwrap();
}

/// Another writer moved the sandbox's state clock to `state_changed_at`, later
/// than the caller saw, after the caller read the row.
///
/// Stands in for a state transition that lands between the caller's read and
/// its claim, as [`lifecycle_moved_under_caller`] does for the lifecycle.
pub fn state_clock_moved_under_caller(conn: &Connection, sandbox_id: &str, state_changed_at: &str) {
    conn.execute(
        "UPDATE sandboxes SET state_changed_at = ?1 WHERE id = ?2",
        params![state_changed_at, sandbox_id],
    )
    .unwrap();
}
