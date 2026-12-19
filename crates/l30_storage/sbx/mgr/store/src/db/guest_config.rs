//! Node-local SQLite persistence for sandbox guest configuration desired and
//! observed apply state.

use super::*;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SandboxGuestConfigLocalState {
    pub config_json: Option<String>,
    pub generation: u64,
    pub applied_generation: u64,
    pub apply_state: Option<String>,
    pub apply_error: Option<String>,
    pub service_generation: Option<String>,
}

/// Read the stored guest configuration desired and apply state for `id`.
pub fn get_guest_config(
    conn: &Connection,
    id: &str,
) -> Result<Option<SandboxGuestConfigLocalState>> {
    let row = conn
        .query_row(
            sql!(
                "SELECT guest_config_json,
                        guest_config_generation,
                        guest_config_applied_generation,
                        guest_config_apply_state,
                        guest_config_apply_error,
                        guest_config_service_generation
                 FROM sandboxes
                 WHERE id = ?1"
            ),
            params![id],
            |row| {
                let generation: i64 = row.get(1)?;
                let applied_generation: i64 = row.get(2)?;
                Ok(SandboxGuestConfigLocalState {
                    config_json: row.get(0)?,
                    generation: u64::try_from(generation).unwrap_or(0),
                    applied_generation: u64::try_from(applied_generation).unwrap_or(0),
                    apply_state: row.get(3)?,
                    apply_error: row.get(4)?,
                    service_generation: row.get(5)?,
                })
            },
        )
        .optional()?;
    Ok(row)
}

/// Persist desired guest configuration (`config_json`, `generation`) for `id`,
/// advancing state to `pending` when `generation >= guest_config_generation`.
/// Returns `true` if a row was updated.
pub fn set_guest_config_desired(
    conn: &Connection,
    id: &str,
    config_json: &str,
    generation: u64,
) -> Result<bool> {
    let generation_i64 = i64::try_from(generation).unwrap_or(i64::MAX);
    let rows = conn.execute(
        sql!(
            "UPDATE sandboxes
             SET guest_config_json = ?1,
                 guest_config_generation = ?2,
                 guest_config_apply_state = 'pending',
                 guest_config_apply_error = NULL
             WHERE id = ?3
               AND guest_config_generation <= ?2"
        ),
        params![config_json, generation_i64, id],
    )?;
    Ok(rows > 0)
}

/// Record the outcome of applying guest configuration to `spaced`.
/// Guarded on `guest_config_generation = attempted_generation` so stale
/// completions cannot overwrite a newer desired generation's `pending` state,
/// while keeping `guest_config_applied_generation` monotonic even when a failed
/// attempt reports `confirmed_applied_generation = 0`.
pub fn record_guest_config_apply(
    conn: &Connection,
    id: &str,
    attempted_generation: u64,
    confirmed_applied_generation: u64,
    apply_state: &str,
    apply_error: Option<&str>,
    service_generation: Option<&str>,
) -> Result<bool> {
    let attempted_i64 = i64::try_from(attempted_generation).unwrap_or(i64::MAX);
    let confirmed_i64 = i64::try_from(confirmed_applied_generation).unwrap_or(i64::MAX);
    let rows = conn.execute(
        sql!(
            "UPDATE sandboxes
             SET guest_config_applied_generation = MAX(guest_config_applied_generation, ?1),
                 guest_config_apply_state = ?2,
                 guest_config_apply_error = ?3,
                 guest_config_service_generation = COALESCE(?4, guest_config_service_generation)
             WHERE id = ?5
               AND guest_config_generation = ?6"
        ),
        params![
            confirmed_i64,
            apply_state,
            apply_error,
            service_generation,
            id,
            attempted_i64
        ],
    )?;
    Ok(rows > 0)
}
