//! Rows whose teardown-suspend driver can resume without a shim poll.

use crate::db::{Connection, Result, ResumableTeardownSuspend};

/// A running teardown owning its generation's suspending row or, when
/// enabled, a resident with a pinned suspend capture. The pin may already
/// be backed up by the time the resumer runs.
pub fn resumable_teardown_suspends(
    conn: &Connection,
    include_resident_captures: bool,
) -> Result<Vec<ResumableTeardownSuspend>> {
    crate::db::resumable_teardown_suspend_rows(conn, include_resident_captures)
}
