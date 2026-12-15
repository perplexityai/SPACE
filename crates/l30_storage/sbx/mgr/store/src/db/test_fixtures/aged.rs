//! Reason (a), time passing: rows whose stored times read as if a chosen age
//! had already elapsed.
//!
//! Every writer stamps these columns from the clock as it runs, so the only
//! way to give a row an age without waiting it out is to rewrite the stamp.
//! Each seed names the writer whose stamp it backdates; the state is one that
//! writer reaches, only older. Each statement is the one a test ran, up to
//! whitespace and, where several sites share it, a literal now bound as a
//! parameter of the same type.

use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::SnapshotId;
use rusqlite::params;

use crate::db::Connection;
use crate::state::SandboxStatus;

/// The sandbox row was last written at the epoch, `updated_at = '0'`, so any
/// quiescence window measured from it (the cluster-deleted eviction's, the
/// discard's) has passed.
///
/// Stands in for every `sandboxes` writer that stamps `updated_at` with the
/// write's time; no writer takes the time from its caller.
pub fn sandbox_quiet_since_epoch(conn: &Connection, sandbox_id: &str) {
    conn.execute(
        "UPDATE sandboxes SET updated_at = '0' WHERE id = ?1",
        params![sandbox_id],
    )
    .unwrap();
}

/// The sandbox row was last written at `updated_at`: a row version a caller
/// decided against, or an age a scan compares with its clock.
///
/// Stands in for the `updated_at` stamp every `sandboxes` writer takes from
/// the clock when it runs.
pub fn sandbox_updated_at(conn: &Connection, sandbox_id: &str, updated_at: &str) {
    conn.execute(
        "UPDATE sandboxes SET updated_at = ?1 WHERE id = ?2",
        params![updated_at, sandbox_id],
    )
    .unwrap();
}

/// The sandbox's last auto-lifecycle event is due (`next_auto_event_at = 1`)
/// and the row was last written at `updated_at`.
///
/// Stands in for the auto-lifecycle state writer, which schedules the next
/// event from the clock, and the `updated_at` stamp of the writes since.
pub fn sandbox_auto_event_due(conn: &Connection, sandbox_id: &str, updated_at: &str) {
    conn.execute(
        "UPDATE sandboxes SET next_auto_event_at = 1, updated_at = ?1 WHERE id = ?2",
        params![updated_at, sandbox_id],
    )
    .unwrap();
}

/// The sandbox entered its current state at `state_changed_at`.
///
/// Stands in for the `update_state_from` edges and the named state writers,
/// which stamp `state_changed_at` with the transition's time.
pub fn sandbox_state_changed_at(conn: &Connection, sandbox_id: &str, state_changed_at: &str) {
    conn.execute(
        "UPDATE sandboxes SET state_changed_at = ?1 WHERE id = ?2",
        params![state_changed_at, sandbox_id],
    )
    .unwrap();
}

/// Every sandbox row entered its current state at `state_changed_at`.
///
/// [`sandbox_state_changed_at`] for every row at once.
pub fn every_sandbox_state_changed_at(conn: &Connection, state_changed_at: &str) {
    conn.execute(
        "UPDATE sandboxes SET state_changed_at = ?1",
        [state_changed_at],
    )
    .unwrap();
}

/// The sandbox row was created at `created_at`, which orders it among the rows
/// discovery and startup recovery list by creation.
///
/// Stands in for the sandbox insert, which stamps `created_at` with the insert's
/// time; rows a test inserts in one second share it.
pub fn sandbox_created_at(conn: &Connection, sandbox_id: &str, created_at: &str) {
    conn.execute(
        "UPDATE sandboxes SET created_at = ?1 WHERE id = ?2",
        params![created_at, sandbox_id],
    )
    .unwrap();
}

/// A sandbox row in `status`, created at the epoch and last written at
/// `updated_at_secs`, as the eviction scans compare ages against. The row
/// carries only the columns the scans read; its `uuid8` is the id's first
/// eight characters.
///
/// Stands in for the sandbox insert and the writes that later stamp
/// `updated_at`; the insert stamps both times with the clock.
pub fn insert_sandbox_updated_at(
    conn: &Connection,
    sandbox_id: &str,
    status: SandboxStatus,
    updated_at_secs: u64,
) {
    let (lifecycle, cleanup_state) = super::state_write_fixtures::stored_columns(status);
    conn.execute(
        "INSERT INTO sandboxes (
             id, uuid8, state, cleanup_state, template, user, runtime, created_at, updated_at,
             process_env_json, auto_lifecycle_json, auto_lifecycle_state_json
         ) VALUES (?1, ?2, ?3, ?5, 'seed', 'u', 'fc', '0', ?4, '{}', '{}', '{}')",
        params![
            sandbox_id,
            sandbox_id
                .get(..8.min(sandbox_id.len()))
                .unwrap_or(sandbox_id),
            lifecycle,
            updated_at_secs.to_string(),
            cleanup_state
        ],
    )
    .unwrap();
}

/// The sandbox's auto-lifecycle activity clocks read `state_json`, a
/// lifecycle-state document whose `last_access_at` and `last_command_at` are
/// chosen epoch seconds.
///
/// Stands in for `update_auto_lifecycle_state`, which takes these times from
/// its caller but also stamps `updated_at` with the clock and rewrites
/// `next_auto_event_at`; this writes only the document.
pub fn auto_lifecycle_activity(conn: &Connection, sandbox_id: &str, state_json: &str) {
    conn.execute(
        "UPDATE sandboxes SET auto_lifecycle_state_json = ?1 WHERE id = ?2",
        params![state_json, sandbox_id],
    )
    .unwrap();
}

/// The sandbox's suspend attempt was admitted at `started_at_secs`.
///
/// Stands in for `begin_suspend`, which stamps `suspend_attempt_started_at`
/// with the admission's time.
pub fn suspend_attempt_started_at(conn: &Connection, sandbox_id: &str, started_at_secs: i64) {
    conn.execute(
        "UPDATE sandboxes SET suspend_attempt_started_at = ?1 WHERE id = ?2",
        params![started_at_secs, sandbox_id],
    )
    .unwrap();
}

/// The sandbox's recorded suspend attempt was admitted `by_secs` earlier than
/// it was. Returns the rows changed: 0 when the row holds no suspend attempt.
///
/// Stands in for the `begin_suspend` stamp, as
/// [`suspend_attempt_started_at`] does, relative to the stamp it wrote.
pub fn suspend_attempt_started_earlier(conn: &Connection, sandbox_id: &str, by_secs: i64) -> usize {
    conn.execute(
        "UPDATE sandboxes
                    SET suspend_attempt_started_at = suspend_attempt_started_at - ?2
                  WHERE id = ?1 AND suspend_attempt_started_at IS NOT NULL",
        params![sandbox_id, by_secs],
    )
    .unwrap()
}

/// The artifact was last touched at the epoch, so a fresh touch shows.
///
/// Stands in for the publication and the lease releases, which stamp
/// `last_touched_at` with the clock.
pub fn local_artifact_idle_since_epoch(conn: &Connection, local_artifact_id: &str) {
    conn.execute(
        "UPDATE local_artifacts SET last_touched_at = '0' WHERE local_artifact_id = ?1",
        [local_artifact_id],
    )
    .unwrap();
}

/// Both artifacts were last touched at the epoch.
///
/// [`local_artifact_idle_since_epoch`] for two artifacts in one statement.
pub fn local_artifacts_idle_since_epoch(conn: &Connection, first: &str, second: &str) {
    conn.execute(
        "UPDATE local_artifacts SET last_touched_at = '0'
          WHERE local_artifact_id IN (?1, ?2)",
        params![first, second],
    )
    .unwrap();
}

/// The artifact was published at the epoch and last touched at second 99, a
/// second before a GC check run at second 100.
///
/// Stands in for the publication's `created_at` stamp and a lease release's
/// `last_touched_at` stamp, both taken from the clock.
pub fn local_artifact_old_but_just_touched(conn: &Connection, local_artifact_id: &str) {
    conn.execute(
        "UPDATE local_artifacts SET created_at = '0', last_touched_at = '99'
              WHERE local_artifact_id = ?1",
        [local_artifact_id],
    )
    .unwrap();
}

/// The artifact was published and last touched at the epoch, so any touch or
/// grace window is measured from a known age.
///
/// Stands in for the publication's `created_at` and `last_touched_at` stamps.
pub fn local_artifact_published_at_epoch(conn: &Connection, local_artifact_id: &str) {
    conn.execute(
        "UPDATE local_artifacts SET created_at = '0', last_touched_at = '0'
          WHERE local_artifact_id = ?1",
        params![local_artifact_id],
    )
    .unwrap();
}

/// The job's retry time has come: `next_attempt_at` is cleared.
///
/// Stands in for the time passing that the job queue's failure write
/// schedules the retry after.
pub fn job_retry_due(conn: &Connection, job_id: &str) {
    conn.execute(
        "UPDATE jobs SET next_attempt_at = NULL WHERE job_id = ?1",
        [job_id],
    )
    .unwrap();
}

/// [`job_retry_due`] for a job still pending. Returns the rows changed: 0 when
/// the job is no longer pending.
pub fn pending_job_retry_due(conn: &Connection, job_id: &str) -> usize {
    conn.execute(
        "UPDATE jobs SET next_attempt_at = NULL WHERE job_id = ?1 AND status = 'pending'",
        params![job_id],
    )
    .unwrap()
}

/// Backdate the sandbox's teardown retry to `seconds_ago` seconds before now.
///
/// Stands in for the time passing after the job queue's failure write
/// scheduled the retry.
pub fn teardown_suspend_backoff_expired(conn: &Connection, sandbox_id: &str, seconds_ago: u32) {
    conn.execute(
        "UPDATE jobs SET next_attempt_at = datetime('now', '-' || ?2 || ' seconds')
          WHERE subject_id = ?1 AND kind = 'teardown_suspend'",
        params![sandbox_id, seconds_ago],
    )
    .unwrap();
}

/// The job was created 16 minutes ago.
///
/// Stands in for the job insert, which stamps `created_at` with the clock.
pub fn job_created_16_minutes_ago(conn: &Connection, job_id: &str) {
    conn.execute(
        "UPDATE jobs SET created_at = datetime('now', '-16 minutes') WHERE job_id = ?1",
        [job_id],
    )
    .unwrap();
}

/// Every job of the subject completed an hour ago, past a failed job's
/// retention.
///
/// Stands in for the job queue's terminal write, which stamps
/// `completed_at` with the clock.
pub fn subject_jobs_completed_an_hour_ago(conn: &Connection, subject_id: &str) {
    conn.execute(
        "UPDATE jobs SET completed_at = datetime('now', '-1 hour') WHERE subject_id = ?1",
        params![subject_id],
    )
    .unwrap();
}

/// The job completed in 2000, past every retention window.
///
/// Stands in for the job queue's terminal write, as
/// [`subject_jobs_completed_an_hour_ago`] does.
pub fn job_completed_in_2000(conn: &Connection, job_id: &str) {
    conn.execute(
        "UPDATE jobs SET completed_at = '2000-01-01 00:00:00' WHERE job_id = ?1",
        [job_id],
    )
    .unwrap();
}

/// [`job_completed_in_2000`] for every job.
pub fn every_job_completed_in_2000(conn: &Connection) {
    conn.execute("UPDATE jobs SET completed_at = '2000-01-01 00:00:00'", [])
        .unwrap();
}

/// A snapshot upload job of `snapshot_id` for the sandbox, in `status`, created
/// at `created_at`.
///
/// Stands in for the upload's enqueue and the job queue's own status writes;
/// the enqueue stamps `created_at` with the clock.
pub fn snapshot_upload_job(
    conn: &Connection,
    job_id: &str,
    sandbox_id: &str,
    status: &str,
    snapshot_id: SnapshotId,
    created_at: &str,
) {
    conn.execute(
        "INSERT INTO jobs (job_id, kind, status, payload, subject_id, created_at)
         VALUES (?1, 'snapshot_upload', ?2, ?3, ?4, ?5)",
        params![
            job_id,
            status,
            format!(r#"{{"snapshot_id":"{snapshot_id}","meta":{{}}}}"#),
            sandbox_id,
            created_at,
        ],
    )
    .unwrap();
}

/// A snapshot upload carrying `payload` that completed five days ago, with job
/// id `019d84bd-280d-7331-99c6-b63377f3a3a2` and no subject.
///
/// Stands in for the upload's enqueue and completion; the completion stamps
/// `completed_at` with the clock.
pub fn snapshot_upload_completed_five_days_ago(conn: &Connection, payload: &str) {
    conn.execute(
        "INSERT INTO jobs (job_id, kind, status, payload, completed_at)
             VALUES ('019d84bd-280d-7331-99c6-b63377f3a3a2', 'snapshot_upload', 'completed', ?1,
                     datetime('now', '-5 days'))",
        [payload],
    )
    .unwrap();
}

/// The quarantine episode's retry time has come: `next_action_after` is
/// cleared.
///
/// Stands in for the time passing after a recovery pass recorded its backoff
/// (`record_quarantine_recovery_no_progress` and the claim).
pub fn quarantine_retry_due(conn: &Connection, sandbox_id: SandboxId) {
    conn.execute(
        "UPDATE sandbox_quarantine_state SET next_action_after = NULL WHERE sandbox_id = ?1",
        params![sandbox_id.to_string()],
    )
    .unwrap();
}

/// [`quarantine_retry_due`] for every episode.
pub fn every_quarantine_retry_due(conn: &Connection) {
    conn.execute(
        "UPDATE sandbox_quarantine_state SET next_action_after = NULL",
        [],
    )
    .unwrap();
}

/// The episode's claim lease and its retry backoff both expired at the epoch.
///
/// Stands in for the time passing after `claim_quarantine_recovery_candidate`
/// stamped the lease and the backoff from the clock.
pub fn quarantine_claim_and_backoff_lapsed_at_epoch(conn: &Connection, sandbox_id: SandboxId) {
    conn.execute(
        "UPDATE sandbox_quarantine_state
                SET claim_expires_at = 0,
                    next_action_after = 0
              WHERE sandbox_id = ?1",
        params![sandbox_id.to_string()],
    )
    .unwrap();
}

/// The episode's claim lease expired at second 1 and its retry is due.
///
/// Stands in for the time passing after the claim, as
/// [`quarantine_claim_and_backoff_lapsed_at_epoch`] does.
pub fn quarantine_claim_lapsed_and_retry_due(conn: &Connection, sandbox_id: SandboxId) {
    conn.execute(
        "UPDATE sandbox_quarantine_state
                SET claim_expires_at = '1', next_action_after = NULL
              WHERE sandbox_id = ?1",
        params![sandbox_id.to_string()],
    )
    .unwrap();
}

/// The episode's claim lease and its retry backoff both expired at second 1.
/// Returns the rows changed: 0 when the episode is no longer recorded.
///
/// Stands in for the time passing after the claim, as
/// [`quarantine_claim_and_backoff_lapsed_at_epoch`] does.
pub fn quarantine_claim_and_backoff_lapsed(conn: &Connection, sandbox_id: SandboxId) -> usize {
    conn.execute(
        "UPDATE sandbox_quarantine_state
                SET claim_expires_at = '1', next_action_after = '1'
              WHERE sandbox_id = ?1",
        params![sandbox_id.to_string()],
    )
    .unwrap()
}

/// The sandbox's execution delete receipt was recorded at `deleted_at_secs`.
///
/// Stands in for the delete's receipt write, which stamps `deleted_at` with
/// the clock.
pub fn delete_receipt_recorded_at(conn: &Connection, sandbox_id: &str, deleted_at_secs: i64) {
    conn.execute(
        "UPDATE sandbox_execution_delete_receipts SET deleted_at = ?1 WHERE sandbox_id = ?2",
        params![deleted_at_secs, sandbox_id],
    )
    .unwrap();
}
