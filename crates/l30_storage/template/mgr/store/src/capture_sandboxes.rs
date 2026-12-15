//! Cleanup obligations for temporary base-snapshot sandboxes, independent
//! of the lifetime of the build and its published snapshots.

use crate::{Connection, Result};
use pplx_space_sql_locator::sql;
use rusqlite::params;

#[derive(Debug)]
pub struct CaptureSandbox {
    pub sandbox_id: String,
    pub template: String,
    pub content_hash: String,
    /// A later absence is conclusive: Create has finished or List saw the ID.
    pub observed: bool,
}

pub fn record_capture(
    conn: &Connection,
    id: &str,
    template: &str,
    hash: &str,
    observed: bool,
) -> Result<()> {
    conn.0.execute(
        sql!(
            "INSERT INTO template_capture_sandboxes (sandbox_id, template, content_hash, observed)
              VALUES (?1, ?2, ?3, ?4)"
        ),
        params![id, template, hash, observed],
    )?;
    Ok(())
}

pub fn observe_capture(conn: &Connection, id: &str) -> Result<()> {
    conn.0.execute(
        sql!("UPDATE template_capture_sandboxes SET observed = 1 WHERE sandbox_id = ?1"),
        [id],
    )?;
    Ok(())
}

pub fn forget_capture(conn: &Connection, id: &str) -> Result<()> {
    conn.0.execute(
        sql!("DELETE FROM template_capture_sandboxes WHERE sandbox_id = ?1"),
        [id],
    )?;
    Ok(())
}

pub fn pending_captures(conn: &Connection) -> Result<Vec<CaptureSandbox>> {
    let mut statement = conn.0.prepare(sql!(
        "SELECT sandbox_id, template, content_hash, observed FROM template_capture_sandboxes"
    ))?;
    let rows = statement.query_map([], |row| {
        Ok(CaptureSandbox {
            sandbox_id: row.get(0)?,
            template: row.get(1)?,
            content_hash: row.get(2)?,
            observed: row.get(3)?,
        })
    })?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}
