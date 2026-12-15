//! What an eviction decides against: a row's activation generations, and
//! whether an upload still reads its artifacts.

use crate::db::{ActivationGenerations, Connection, Result};

/// Redeliver accepted drain work until normal cleanup-job pruning. No
/// execution identity is reconstructed from row absence or a high-water mark.
pub fn retired_drain_pods(
    conn: &Connection,
    seal: u64,
) -> Result<Vec<crate::db::cleanup_jobs::CleanupWork>> {
    use crate::db::cleanup_jobs;
    let mut stmt = conn.prepare(
        "SELECT payload FROM jobs WHERE kind = ?1 AND status IN ('completed','pending','running')
         AND json_valid(payload) AND json_extract(payload, '$.retired_pod.drain_generation') = ?2",
    )?;
    let mut rows = stmt.query(rusqlite::params![
        cleanup_jobs::KIND,
        pplx_space_sqlite::SqliteU64(seal)
    ])?;
    let mut jobs = Vec::new();
    while let Some(row) = rows.next()? {
        if let Ok(work) = cleanup_jobs::decode(&row.get::<_, String>(0)?)
            && work.completion == crate::db::CleanupCompletion::DeleteRow
            && work
                .retired_pod
                .as_ref()
                .is_some_and(|pod| pod.drain_generation == seal)
        {
            jobs.push(work);
        }
    }
    Ok(jobs)
}

/// A sealed, settled suspend eligible to request exact disposal.
pub fn suspend_disposal(
    conn: &Connection,
    sandbox: pplx_space_sandbox_model::SandboxId,
    seal: u64,
) -> Result<Option<crate::db::SuspendDisposal>> {
    crate::db::suspend_disposal(conn, sandbox, seal)
}

/// `sandbox_id`'s activation generations, as a witness
/// [`crate::db::claim_stale_upgrade_copy_for_eviction`] re-asserts; `None`
/// without a row.
pub fn activation_generations(
    conn: &Connection,
    sandbox_id: &str,
) -> Result<Option<ActivationGenerations>> {
    crate::db::activation_generations(conn, sandbox_id)
}

/// Whether an upload of `sandbox_id`'s artifacts is pending, running or
/// still cancelling.
pub fn snapshot_upload_in_flight(conn: &Connection, sandbox_id: &str) -> Result<bool> {
    crate::db::snapshot_upload_in_flight(conn, sandbox_id)
}
