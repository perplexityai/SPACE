//! The executions that run for a user.

use pplx_space_sandbox_model::SandboxActivationAttemptId;
use pplx_space_sql_locator::sql;

use crate::db::{Connection, Result};
use crate::state::SandboxState;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RunningExecution {
    pub sandbox_id: String,
    pub usage_owner_json: Option<String>,
    pub execution: SandboxActivationAttemptId,
}

/// Every started sandbox that no cleanup owns and that is not an idle pool
/// member, with its node execution. Reads only the columns that decide this,
/// because it runs every minute on the connection that lifecycle work shares.
/// A row whose id or execution does not decode is left out.
pub fn running_executions(conn: &Connection) -> Result<Vec<RunningExecution>> {
    let mut statement = conn.prepare(sql!(
        "SELECT id, node_execution_id, usage_owner_json FROM sandboxes
         WHERE unowned_state = ?1 AND pool_template IS NULL
           AND unclaimed_pool_slot = 0 AND node_execution_id IS NOT NULL"
    ))?;
    let rows = statement
        .query_map([SandboxState::Started.as_str()], |row| {
            Ok(decode_running_execution(row))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(rows.into_iter().flatten().collect())
}

/// Decode `id, node_execution_id`; `None`, with a warning, if either is
/// unreadable.
pub(in crate::db) fn decode_running_execution(row: &rusqlite::Row<'_>) -> Option<RunningExecution> {
    let decoded = row.get::<_, String>(0).ok().and_then(|sandbox_id| {
        let execution = row.get::<_, String>(1).ok()?.parse().ok()?;
        Some(RunningExecution {
            usage_owner_json: row.get(2).ok(),
            sandbox_id,
            execution,
        })
    });
    if decoded.is_none() {
        tracing::warn!(
            sandbox_id = ?row.get_ref(0),
            "skipping sandbox with an unreadable node execution"
        );
    }
    decoded
}
