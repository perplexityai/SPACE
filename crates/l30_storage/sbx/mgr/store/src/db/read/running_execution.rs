//! One sandbox's execution, while it runs for a user.

use pplx_space_sql_locator::sql;
use rusqlite::params;

use crate::db::handle::OptionalExtension as _;
use crate::db::scan::{RunningExecution, decode_running_execution};
use crate::db::{Connection, Result};
use crate::state::SandboxState;

/// What [`crate::db::scan::running_executions`] lists for `sandbox_id`, `None`
/// if it lists nothing.
pub fn running_execution(conn: &Connection, sandbox_id: &str) -> Result<Option<RunningExecution>> {
    conn.query_row(
        sql!(
            "SELECT id, node_execution_id, usage_owner_json FROM sandboxes
             WHERE id = ?1 AND unowned_state = ?2 AND pool_template IS NULL
               AND unclaimed_pool_slot = 0 AND node_execution_id IS NOT NULL"
        ),
        params![sandbox_id, SandboxState::Started.as_str()],
        |row| Ok(decode_running_execution(row)),
    )
    .optional()
    .map(Option::flatten)
}
