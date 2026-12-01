//! `restoring` rows a failed restore from a remote copy left behind.

use crate::db::{Connection, Result};
use pplx_space_sql_locator::sql;
use rusqlite::OptionalExtension as _;

/// The one statement behind [`abandoned_remote_restores`] and
/// [`is_abandoned_remote_restore`]: every row, or only `?1`'s when it is
/// bound, that a restore from a remote copy left in `restoring` after its
/// staging failed (`failure_reason`, which only
/// `mark_cross_node_restore_staging_failed` and its recovery-claim twin
/// write while a row stays `restoring`) and that nothing on the node owns or
/// holds bytes for: no pin or suspend predecessor, no artifact row, no
/// runtime field, no cleanup intent or episode, no quarantine state (a
/// recovery claim), no restore transfer scope (its hidden staging
/// directory), no runtime upgrade, and not a warm-pool member. The row's own
/// directories, and an operation that holds the sandbox's staging lock, are
/// the caller's to rule out: the database can't see either.
const ABANDONED_REMOTE_RESTORES: &str = sql!(
    "SELECT s.id
       FROM sandboxes AS s
      WHERE (?1 IS NULL OR s.id = ?1)
        AND s.unowned_state = 'restoring'
        AND s.restore_origin = 'remote'
        AND s.failure_reason IS NOT NULL
        AND s.current_local_artifact_id IS NULL
        AND s.suspend_predecessor_artifact_id IS NULL
        AND s.cleanup_completion IS NULL
        AND s.cleanup_keep_filesystem IS NULL
        AND s.uid IS NULL
        AND s.slot IS NULL
        AND s.guest_cid IS NULL
        AND s.pid IS NULL
        AND s.spaced_host_pid IS NULL
        AND s.netgtw_pid IS NULL
        AND s.vsock_uds_path IS NULL
        AND s.api_socket_path IS NULL
        AND s.pool_template IS NULL
        AND NOT EXISTS (SELECT 1 FROM local_artifacts AS a WHERE a.sandbox_id = s.id)
        AND NOT EXISTS (SELECT 1 FROM sandbox_cleanup_episodes AS e WHERE e.sandbox_id = s.id)
        AND NOT EXISTS (SELECT 1 FROM sandbox_quarantine_state AS q WHERE q.sandbox_id = s.id)
        AND NOT EXISTS (
            SELECT 1 FROM sandbox_restore_transfer_scopes AS t WHERE t.sandbox_id = s.id
        )
        AND NOT EXISTS (SELECT 1 FROM sandbox_runtime_upgrades AS u WHERE u.sandbox_id = s.id)
      ORDER BY s.id"
);

/// The ids, in order, of every row a failed restore from a remote copy left
/// in `restoring` that nothing in the database owns or holds bytes for
/// ([`ABANDONED_REMOTE_RESTORES`]).
pub fn abandoned_remote_restores(conn: &Connection) -> Result<Vec<String>> {
    let mut statement = conn.prepare_cached(ABANDONED_REMOTE_RESTORES)?;
    Ok(statement
        .query_map([Option::<&str>::None], |row| row.get(0))?
        .collect::<rusqlite::Result<_>>()?)
}

/// Whether `sandbox_id`'s row is one [`abandoned_remote_restores`] lists.
pub fn is_abandoned_remote_restore(conn: &Connection, sandbox_id: &str) -> Result<bool> {
    Ok(conn
        .prepare_cached(ABANDONED_REMOTE_RESTORES)?
        .query_row([Some(sandbox_id)], |row| row.get::<_, String>(0))
        .optional()?
        .is_some())
}
