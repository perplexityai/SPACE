//! Lifecycle artifacts without a durable remote copy.

use crate::db::local_artifact_leases::PendingBackup;
use crate::db::{Connection, Result};

/// Every sandbox, in id order, whose pinned artifact has no backup-completed
/// stamp or names no artifact row the sandbox owns.
pub fn pending_backups(conn: &Connection) -> Result<Vec<PendingBackup>> {
    crate::db::local_artifact_leases::list_pending_backups(conn)
}

/// Every sandbox, in id order, whose pin names an artifact id no
/// `local_artifacts` row has, whatever sandbox would own it: a subset of
/// [`pending_backups`], with nothing in the registry to upload. Whether the
/// node still holds bytes of the artifact is the caller's to find out.
pub fn pins_without_artifact_rows(conn: &Connection) -> Result<Vec<PendingBackup>> {
    crate::db::local_artifact_leases::list_pins_without_artifact_rows(conn)
}
