//! What an eviction decides against: a row's activation generations, and
//! whether an upload still reads its artifacts.

use crate::db::{ActivationGenerations, Connection, Result};
use pplx_space_sql_locator::sql;

/// A drain plan may be finished with durable rows still present. Absence
/// needs the stronger, whole-store observation on both sides of the walk.
pub fn sealed_store_empty(conn: &Connection, seal: u64) -> Result<bool> {
    if !super::activation_seal(conn)?.is_some_and(|s| s.sealed && s.generation == seal) {
        return Ok(false);
    }
    conn.query_row(sql!(
        "SELECT NOT EXISTS (SELECT 1 FROM sandboxes)
            AND NOT EXISTS (SELECT 1 FROM local_artifacts)
            AND NOT EXISTS (SELECT 1 FROM sandbox_restore_transfer_scopes)
            AND NOT EXISTS (SELECT 1 FROM sandbox_open_route_activations)
            AND NOT EXISTS (SELECT 1 FROM sandbox_cleanup_episodes)
            AND NOT EXISTS (SELECT 1 FROM jobs WHERE status NOT IN ('completed','cancelled','failed'))"
    ), [], |row| row.get(0))
}

/// Redeliver accepted drain work until normal cleanup-job pruning. No
/// execution identity is reconstructed from row absence or a high-water mark.
pub fn retired_drain_pods(
    conn: &Connection,
    seal: u64,
) -> Result<Vec<(crate::db::cleanup_jobs::CleanupWork, bool)>> {
    use crate::db::cleanup_jobs;
    // AlreadyApplied can complete an older job under a *later* delete
    // receipt. Only equality can attribute completion to this execution.
    let mut stmt = conn.prepare(sql!(
        "SELECT j.payload, j.status = 'completed' AND EXISTS (
            SELECT 1 FROM sandbox_execution_delete_receipts r
             WHERE r.sandbox_id = j.subject_id AND r.deleted_at BETWEEN ?3 AND ?4
               AND r.execution_generation = json_extract(j.payload, '$.execution_generation')
               AND r.sandbox_id = json_extract(j.payload, '$.sandbox_id'))
         FROM jobs j WHERE j.kind = ?1 AND j.status IN ('completed','pending','running')
           AND json_valid(j.payload) AND json_extract(j.payload, '$.retired_pod.drain_generation') = ?2"
    ))?;
    let now = crate::db::now_epoch_i64()?;
    let mut rows = stmt.query(rusqlite::params![
        cleanup_jobs::KIND,
        pplx_space_sqlite::SqliteU64(seal),
        now.saturating_sub(crate::db::EXECUTION_DELETE_RECEIPT_RETENTION_SECS),
        now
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
            jobs.push((work, row.get(1)?));
        }
    }
    Ok(jobs)
}

/// A completed split Create, not an activation rollback to Created.
pub fn created_initialization(
    conn: &Connection,
    sandbox: pplx_space_sandbox_model::SandboxId,
    node: pplx_space_accounts::NodeId,
    seal: u64,
) -> Result<Option<crate::db::CreatedInitialization>> {
    crate::db::created_initialization(conn, sandbox, node, seal)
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
