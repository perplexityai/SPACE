//! `jobs` rows of the snapshot-upload pipeline, and the backup markers its
//! completed jobs prove.

use crate::db::{Connection, OptionalExtension as _, Result};
use pplx_space_accounts::JobId;
use pplx_space_snapshot_model::LocalArtifactId;
use rusqlite::params;

/// The `jobs.kind` of the snapshot-upload pipeline's jobs.
pub const SNAPSHOT_UPLOAD_JOB_KIND: &str = "snapshot_upload";

/// The scheduler promotes waiting jobs. A running upload also needs the
/// higher priority for transfers it hasn't submitted yet. Don't change
/// its lease, retry deadline, payload or current execution slot.
pub fn promote_active_upload(
    conn: &Connection,
    job_id: &JobId,
    priority: crate::db::jobs::JobPriority,
) -> Result<()> {
    conn.execute(
        "UPDATE jobs SET priority = ?3
         WHERE job_id = ?1 AND kind = ?2 AND status IN ('pending', 'running') AND priority < ?3",
        params![job_id, SNAPSHOT_UPLOAD_JOB_KIND, priority.get()],
    )?;
    Ok(())
}

/// The dedup key of every upload of the local artifact `local_artifact_id`,
/// whichever path enqueues it: a node-local suspend, a teardown suspend,
/// `EnqueueArtifactBackup` or a reupload. A caller that submits under it joins
/// the artifact's active upload instead of uploading it again, and one that
/// looks the artifact's upload up finds the newest of them.
pub fn artifact_backup_dedup_key(local_artifact_id: LocalArtifactId) -> String {
    local_artifact_id.to_string()
}

/// Give back the attempt a restart interrupted: every running job of `kind`
/// with attempts left loses one; the number refunded.
pub fn refund_interrupted_running_attempts(conn: &Connection, kind: &str) -> Result<usize> {
    conn.execute(
        "UPDATE jobs
         SET attempts = attempts - 1
         WHERE kind = ?1 AND status = 'running' AND attempts > 0",
        params![kind],
    )
}

/// Replace a pending or running job's payload; the number of rows changed.
pub fn replace_active_job_payload(
    conn: &Connection,
    payload: &str,
    job_id: &JobId,
    kind: &str,
) -> Result<usize> {
    conn.execute(
        "UPDATE jobs SET payload = ?1
         WHERE job_id = ?2 AND kind = ?3 AND status IN ('pending', 'running')",
        params![payload, job_id, kind],
    )
}

/// Set a pending or running snapshot-upload job's recorded failure scope,
/// and only that field of its payload: a handoff can persist transfer IDs
/// into the same payload while the attempt runs. The number of rows changed.
pub fn set_upload_failure_scope(conn: &Connection, job_id: &JobId, scope: &str) -> Result<usize> {
    conn.execute(
        "UPDATE jobs SET payload = json_set(payload, '$.failure_scope', ?1)
         WHERE job_id = ?2 AND kind = ?3 AND status IN ('pending', 'running')",
        params![scope, job_id, SNAPSHOT_UPLOAD_JOB_KIND],
    )
}

/// What [`end_unsubmitted_upload_job`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UnsubmittedUploadEnd {
    /// It failed the job permanently.
    Ended,
    /// It left the job alone, since the job wasn't running or its payload
    /// named transfers. Carries the payload as it stands, `None` for a job
    /// that is gone.
    Kept(Option<String>),
}

/// Fail a running snapshot-upload job permanently with `error`, as the worker
/// records a permanent failure, but only while its payload names no transfer,
/// and mark its payload `superseded`, which the worker ends a job this way
/// for. One statement, so a handoff that persists transfer IDs into the
/// payload, which requires a pending or running job, either did so first and
/// keeps the job, or finds it ended, and one that registers the attempt
/// afterwards finds the mark with the end. A payload that isn't JSON is left
/// alone; `CASE` keeps `json_array_length` off it, as SQLite needn't
/// short-circuit `AND`. A job this leaves alone is read back under the same
/// connection.
pub fn end_unsubmitted_upload_job(
    conn: &Connection,
    job_id: &JobId,
    error: &str,
) -> Result<UnsubmittedUploadEnd> {
    let changed = conn.execute(
        "UPDATE jobs
         SET status = 'failed', error_kind = ?3, error = ?4, failure_reason = NULL,
             completed_at = datetime('now'),
             payload = json_set(payload, '$.superseded', json('true'))
         WHERE job_id = ?1 AND kind = ?2 AND status = 'running'
           AND CASE WHEN json_valid(payload)
                    THEN json_array_length(payload, '$.job_ids') END IS 0",
        params![
            job_id,
            SNAPSHOT_UPLOAD_JOB_KIND,
            pplx_space_common_jobs::JobFailureKind::Permanent.as_str(),
            error
        ],
    )?;
    if changed == 1 {
        return Ok(UnsubmittedUploadEnd::Ended);
    }
    let payload = conn
        .query_row(
            "SELECT payload FROM jobs WHERE job_id = ?1 AND kind = ?2",
            params![job_id, SNAPSHOT_UPLOAD_JOB_KIND],
            |row| row.get(0),
        )
        .optional()?;
    Ok(UnsubmittedUploadEnd::Kept(payload))
}

/// How many snapshot-upload jobs under `dedup_key` failed permanently with a
/// recorded failure scope other than `excluded_scope`. A payload that
/// recorded no scope, or isn't JSON, counts; `CASE` keeps `json_extract`
/// off a payload that isn't, since SQLite needn't short-circuit `AND`.
pub fn count_permanent_upload_failures_outside_scope(
    conn: &Connection,
    dedup_key: &str,
    excluded_scope: &str,
) -> Result<u64> {
    let count: i64 = conn.query_row(
        "SELECT COUNT(*) FROM jobs
         WHERE kind = ?1 AND dedup_key = ?2 AND status = 'failed' AND error_kind = ?3
           AND CASE WHEN json_valid(payload)
                    THEN json_extract(payload, '$.failure_scope') END IS NOT ?4",
        params![
            SNAPSHOT_UPLOAD_JOB_KIND,
            dedup_key,
            pplx_space_common_jobs::JobFailureKind::Permanent.as_str(),
            excluded_scope
        ],
        |row| row.get(0),
    )?;
    Ok(u64::try_from(count).unwrap_or_default())
}

/// The highest job rowid, `None` for an empty table.
pub fn max_job_rowid(conn: &Connection) -> Result<Option<i64>> {
    conn.query_row("SELECT MAX(rowid) FROM jobs", [], |r| r.get(0))
}

/// Visit up to `limit` completed snapshot-upload jobs with rowids in
/// `(after, through]`, in rowid order, with the scan's timestamp, each rowid
/// and its payload or the error reading it. The timestamp is taken once the
/// statement is bound, before the first row is read. The statement stays open
/// while `visit` runs, so `visit` may write through the same connection; its
/// error stops the scan.
pub fn visit_completed_upload_payloads(
    conn: &Connection,
    after: i64,
    through: i64,
    limit: i64,
    mut visit: impl FnMut(&str, i64, Result<String>) -> Result<()>,
) -> Result<()> {
    let mut statement = conn.prepare(
        "SELECT rowid, payload FROM jobs
         WHERE kind = 'snapshot_upload' AND status = 'completed'
           AND rowid > ?1 AND rowid <= ?2 ORDER BY rowid LIMIT ?3",
    )?;
    let mut rows = statement.query(params![after, through, limit])?;
    let now = crate::db::now()?;
    while let Some(row) = rows.next()? {
        visit(
            &now,
            row.get(0)?,
            row.get::<_, String>(1).map_err(crate::db::Error::from),
        )?;
    }
    Ok(())
}

/// Stamp `backup_completed_at` on an artifact that has none; the number of
/// rows changed.
pub fn stamp_backup_completed_if_unset(
    conn: &Connection,
    now: &str,
    local_artifact_id: &str,
) -> Result<usize> {
    conn.execute(
        "UPDATE local_artifacts SET backup_completed_at = ?1
         WHERE local_artifact_id = ?2 AND backup_completed_at IS NULL",
        params![now, local_artifact_id],
    )
}

/// Whether an artifact row exists.
pub fn local_artifact_exists(conn: &Connection, local_artifact_id: &str) -> Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM local_artifacts WHERE local_artifact_id = ?1)",
        params![local_artifact_id],
        |r| r.get(0),
    )
}
