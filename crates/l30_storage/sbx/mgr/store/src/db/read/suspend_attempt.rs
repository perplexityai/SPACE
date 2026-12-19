use crate::db::{Connection, OptionalExtension as _, Result};
use pplx_space_snapshot_model::LocalArtifactId;

/// The attempt admitted by the lifecycle transition. Its clock is not a row
/// update time or a file mtime, and is never renewed by recovery.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SuspendAttempt {
    pub artifact_id: LocalArtifactId,
    pub started_at: i64,
}

pub fn suspend_attempt(conn: &Connection, id: &str) -> Result<Option<SuspendAttempt>> {
    conn.query_row(
        "SELECT suspend_attempt_artifact_id, suspend_attempt_started_at FROM sandboxes
         WHERE id = ?1 AND suspend_attempt_artifact_id IS NOT NULL",
        [id],
        |row| {
            Ok(SuspendAttempt {
                artifact_id: row.get::<_, String>(0)?.parse().map_err(|e| {
                    rusqlite::Error::FromSqlConversionFailure(
                        0,
                        rusqlite::types::Type::Text,
                        Box::new(e),
                    )
                })?,
                started_at: row.get::<_, crate::db::timestamps::EpochSeconds>(1)?.get(),
            })
        },
    )
    .optional()
}

/// Pins that staging reclamation must preserve even after an attempt finishes.
pub fn suspend_staging_pins(conn: &Connection, id: &str) -> Result<Vec<LocalArtifactId>> {
    Ok(conn.query_row(
        "SELECT current_local_artifact_id, suspend_predecessor_artifact_id FROM sandboxes WHERE id = ?1",
        [id], |row| [row.get::<_, Option<String>>(0)?, row.get::<_, Option<String>>(1)?]
            .into_iter().enumerate().filter_map(|(index, value)| value.map(|value| (index, value)))
            .map(|(index, value)| value.parse().map_err(|error| rusqlite::Error::FromSqlConversionFailure(index, rusqlite::types::Type::Text, Box::new(error))))
            .collect::<rusqlite::Result<Vec<_>>>(),
    ).optional()?.unwrap_or_default())
}

/// The restore upgrade attempt whose committed disk the row was bound to, if
/// any. It outlives later suspends, so it still names that attempt once the
/// row carries a new pin. A missing row reads as `None`.
pub fn restore_upgrade_bound_attempt(
    conn: &Connection,
    id: &str,
) -> Result<Option<pplx_space_sandbox_model::SandboxActivationAttemptId>> {
    let raw: Option<Option<String>> = conn
        .query_row(
            "SELECT restore_upgrade_bound_attempt_id FROM sandboxes WHERE id = ?1",
            [id],
            |row| row.get(0),
        )
        .optional()?;
    Ok(raw
        .flatten()
        .map(|raw| {
            raw.parse().map_err(|e| {
                rusqlite::Error::FromSqlConversionFailure(
                    0,
                    rusqlite::types::Type::Text,
                    Box::new(e),
                )
            })
        })
        .transpose()?)
}

/// The restore upgrade attempt this manager last recorded staging a disk
/// for, if any. A missing row reads as `None`.
pub fn restore_upgrade_staged_attempt(
    conn: &Connection,
    id: &str,
) -> Result<Option<pplx_space_sandbox_model::SandboxActivationAttemptId>> {
    let sql = "SELECT restore_upgrade_staged_attempt_id FROM sandboxes WHERE id = ?1";
    let raw: Option<Option<String>> = conn.query_row(sql, [id], |row| row.get(0)).optional()?;
    let parse = |raw: String| raw.parse().map_err(|e| Box::new(e) as Box<_>);
    Ok(raw.flatten().map(parse).transpose().map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, e)
    })?)
}
