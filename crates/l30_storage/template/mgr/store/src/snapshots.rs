//! `template_snapshots`: the base snapshots captured from a build, one per
//! compute shape, and the independent cleanup journal for capture sandboxes.

use rusqlite::params;

use pplx_space_sql_locator::sql;

use crate::{Connection, Result};
use pplx_space_template_model::TemplateCachePartition;

use crate::codec::parse_cache_partition;
use crate::now;

pub struct CaptureSandbox {
    pub sandbox_id: String,
    pub template: String,
    pub content_hash: String,
    /// Absence is conclusive only after Create or inventory proved existence.
    pub observed: bool,
}

pub fn record_capture(conn: &Connection, id: &str, template: &str, hash: &str) -> Result<()> {
    conn.0.execute(
        sql!(
            "INSERT INTO template_capture_sandboxes (sandbox_id, template, content_hash)
              VALUES (?1, ?2, ?3)"
        ),
        params![id, template, hash],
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

pub struct SnapshotRow {
    pub name: String,
    pub content_hash: String,
    pub cache_partition: TemplateCachePartition,
    pub vcpu: u32,
    pub memory_mib: u32,
    pub snapshot_hash: String,
    pub built_at: String,
}

fn snapshot_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<SnapshotRow> {
    Ok(SnapshotRow {
        name: row.get(0)?,
        content_hash: row.get(1)?,
        cache_partition: parse_cache_partition(&row.get::<_, String>(2)?, 2)?,
        vcpu: row.get(3)?,
        memory_mib: row.get(4)?,
        snapshot_hash: row.get(5)?,
        built_at: row.get(6)?,
    })
}

/// One base snapshot: a build and the compute shape it was captured at.
#[derive(Clone, Copy)]
pub struct SnapshotKey<'a> {
    pub name: &'a str,
    pub content_hash: &'a str,
    pub cache_partition: TemplateCachePartition,
    pub vcpu: u32,
    pub memory_mib: u32,
}

pub fn get_snapshot(conn: &Connection, key: SnapshotKey<'_>) -> Result<Option<SnapshotRow>> {
    let mut stmt = conn.0.prepare(sql!(
        "SELECT name, content_hash, cache_partition, vcpu, memory_mib, snapshot_hash, built_at
         FROM template_snapshots
         WHERE name = ?1 AND content_hash = ?2 AND cache_partition = ?3 AND vcpu = ?4 AND memory_mib = ?5"
    ))?;
    let mut rows = stmt.query_map(
        params![
            key.name,
            key.content_hash,
            key.cache_partition.key(),
            key.vcpu,
            key.memory_mib
        ],
        snapshot_row,
    )?;
    match rows.next() {
        Some(Ok(row)) => Ok(Some(row)),
        _ => Ok(None),
    }
}

pub fn upsert_snapshot(conn: &Connection, key: SnapshotKey<'_>, snapshot_hash: &str) -> Result<()> {
    let ts = now();
    conn.0.execute(
        sql!("INSERT INTO template_snapshots (name, content_hash, cache_partition, vcpu, memory_mib, snapshot_hash, built_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
         ON CONFLICT(name, content_hash, cache_partition, vcpu, memory_mib) DO UPDATE SET snapshot_hash = ?6, built_at = ?7"),
        params![
            key.name,
            key.content_hash,
            key.cache_partition.key(),
            key.vcpu,
            key.memory_mib,
            snapshot_hash,
            ts
        ],
    )?;
    Ok(())
}

pub fn list_snapshots(
    conn: &Connection,
    name: &str,
    content_hash: &str,
    cache_partition: TemplateCachePartition,
) -> Result<Vec<SnapshotRow>> {
    let mut stmt = conn.0.prepare(sql!(
        "SELECT name, content_hash, cache_partition, vcpu, memory_mib, snapshot_hash, built_at
         FROM template_snapshots WHERE name = ?1 AND content_hash = ?2 AND cache_partition = ?3
         ORDER BY vcpu ASC, memory_mib ASC"
    ))?;
    let rows = stmt.query_map(
        params![name, content_hash, cache_partition.key()],
        snapshot_row,
    )?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

pub fn delete_snapshots_for_build(
    conn: &Connection,
    name: &str,
    content_hash: &str,
    cache_partition: TemplateCachePartition,
) -> Result<()> {
    conn.0.execute(
        sql!(
            "DELETE FROM template_snapshots
         WHERE name = ?1 AND content_hash = ?2 AND cache_partition = ?3"
        ),
        params![name, content_hash, cache_partition.key()],
    )?;
    Ok(())
}

pub fn delete_snapshot(conn: &Connection, key: SnapshotKey<'_>) -> Result<()> {
    conn.0.execute(
        sql!("DELETE FROM template_snapshots
         WHERE name = ?1 AND content_hash = ?2 AND cache_partition = ?3 AND vcpu = ?4 AND memory_mib = ?5"),
        params![
            key.name,
            key.content_hash,
            key.cache_partition.key(),
            key.vcpu,
            key.memory_mib
        ],
    )?;
    Ok(())
}
