//! Reason (c), another release's rows: values an older release stored, or a
//! newer one may store, that this build's writers never write.
//!
//! A node's database outlives the binary that wrote it, in both directions
//! across a deploy or a rollback, and this build reads such rows through an
//! arm for legacy or unknown values. Its own writers bind only the values it
//! knows, so a test reaches those arms only by writing the other release's
//! value itself. Each seed names the release's write it stands in for.

use pplx_space_sandbox_model::SandboxId;
use rusqlite::params;

use crate::db::{Connection, TEARDOWN_SUSPEND_JOB_KIND, seed_historical_lifecycle_rows};
use crate::state::SandboxState;

/// `updated_at` as releases before whole epoch seconds stored it, SQLite UTC
/// text (`db/timestamps.rs` still reads it): not digits, so the eviction scans
/// treat the row as malformed.
pub const SQLITE_UTC_UPDATED_AT: &str = "2026-09-30 12:00:00";

/// The sandbox row was last written by a release that stamped `updated_at` as
/// [`SQLITE_UTC_UPDATED_AT`] text. Every current writer stamps epoch seconds.
pub fn sqlite_utc_updated_at(conn: &Connection, sandbox_id: &str) {
    conn.execute(
        "UPDATE sandboxes SET updated_at = ?1 WHERE id = ?2",
        params![SQLITE_UTC_UPDATED_AT, sandbox_id],
    )
    .unwrap();
}

/// A row from before sandbox-manager assigned node execution identities.
pub fn unbound_node_execution(conn: &Connection, sandbox_id: &str) {
    conn.execute(
        "UPDATE sandboxes SET node_execution_id = NULL WHERE id = ?1",
        [sandbox_id],
    )
    .unwrap();
}

/// The sandbox row holds `state`, a lifecycle this build doesn't know: the
/// pre-validation history an older release kept, or a newer release's
/// value.
///
/// This build's lifecycle validators refuse the value, so they are suspended
/// around the write ([`seed_historical_lifecycle_rows`]) and restored after
/// it.
pub fn newer_worker_state(conn: &Connection, sandbox_id: &str, state: &str) {
    seed_historical_lifecycle_rows(conn, |conn| {
        conn.execute(
            "UPDATE sandboxes SET state = ?2 WHERE id = ?1",
            params![sandbox_id, state],
        )
        .unwrap();
    });
}

/// [`newer_worker_state`] with the lifecycle `future_state`, on every sandbox
/// row but `keep`.
pub fn newer_worker_state_on_every_row_but(conn: &Connection, keep: &str) {
    seed_historical_lifecycle_rows(conn, |conn| {
        conn.execute(
            "UPDATE sandboxes SET state = 'future_state' WHERE id != ?1",
            [keep],
        )
        .unwrap();
    });
}

/// [`newer_worker_state`] with the lifecycle `state_from_newer_worker` under a
/// `mark_stopped` cleanup completion, as a newer worker's cleanup writer could
/// leave it.
pub fn newer_worker_state_under_cleanup(conn: &Connection, sandbox_id: &str) {
    seed_historical_lifecycle_rows(conn, |conn| {
        conn.execute(
            "UPDATE sandboxes
                        SET state = 'state_from_newer_worker',
                            cleanup_completion = 'mark_stopped'
                      WHERE id = ?1",
            [sandbox_id],
        )
        .unwrap();
    });
}

/// The sandbox's quarantine records a reason this build doesn't know,
/// `reason_added_by_newer_sbx_manager`.
///
/// Stands in for a newer release's quarantine writer; this build's writers
/// bind a `SandboxQuarantineReasonCode`.
pub fn newer_quarantine_reason(conn: &Connection, sandbox_id: &str) {
    conn.execute(
        "UPDATE sandbox_quarantine_state
                    SET reason_code = 'reason_added_by_newer_sbx_manager'
                  WHERE sandbox_id = ?1",
        [sandbox_id],
    )
    .unwrap();
}

/// An `entered_quarantine` row of `sandbox_quarantine_history` for
/// `sandbox_id`, with its own row and episode ids.
///
/// Stands in for the quarantine-entry insert of the releases that wrote the
/// table; this build writes no history.
pub fn quarantine_history_entry(conn: &Connection, sandbox_id: &str) {
    conn.execute(
        "INSERT INTO sandbox_quarantine_history (
             id, quarantine_id, sandbox_id, occurred_at, source, action,
             reason_code, message, next_action, evidence_json
         )
         VALUES (?1, ?2, ?3, '1790000000', 'sbx_manager', 'entered_quarantine',
                 'pause_failed', 'pause failed', 'requires_operator_attention', '{}')",
        params![
            uuid::Uuid::now_v7().to_string(),
            uuid::Uuid::now_v7().to_string(),
            sandbox_id
        ],
    )
    .unwrap();
}

/// A newer release's teardown-suspend job for `subject_id`, whose payload moved
/// the generation this build reads.
///
/// Stands in for that release's teardown-suspend enqueue.
pub fn newer_teardown_suspend_job(conn: &Connection, job_id: &str, subject_id: &str) {
    conn.execute(r#"INSERT INTO jobs (job_id, kind, subject_id, payload) VALUES (?1, 'teardown_suspend', ?2, '{"execution":{"generation":7}}')"#, params![job_id, subject_id]).unwrap();
}

/// The sandbox's teardown-suspend job payload is `not json`, which this build
/// can't decode and startup recovery, the resumer and the after-staging
/// durability read are built to survive.
///
/// Stands in for another release's teardown-suspend enqueue; this build's
/// serializes the payload it reads.
pub fn unreadable_teardown_suspend_payload(conn: &Connection, subject_id: &str) {
    conn.execute(
        "UPDATE jobs SET payload = 'not json' WHERE kind = ?1 AND subject_id = ?2",
        params![TEARDOWN_SUSPEND_JOB_KIND, subject_id],
    )
    .unwrap();
}

/// A teardown-suspend job for `subject_id` whose payload is `malformed`, as
/// [`unreadable_teardown_suspend_payload`] describes.
pub fn unreadable_teardown_suspend_job(conn: &Connection, job_id: &str, subject_id: &str) {
    conn.execute(
        "INSERT INTO jobs (job_id, kind, subject_id, payload)
                 VALUES (?1, ?2, ?3, 'malformed')",
        params![job_id, TEARDOWN_SUSPEND_JOB_KIND, subject_id],
    )
    .unwrap();
}

/// The sandbox row is `failed`. Returns the rows changed.
///
/// The initial public release wrote the `failed` lifecycle and the lifecycle
/// validators still admit it, so a node's database may still hold one; no
/// current writer stores it, and no migration or repair converts it.
pub fn failed_lifecycle(conn: &Connection, sandbox_id: &str) -> usize {
    conn.execute(
        "UPDATE sandboxes SET state = 'failed' WHERE id = ?1",
        [sandbox_id],
    )
    .unwrap()
}

/// [`failed_lifecycle`], also clearing the row's cleanup owner: a `failed` row
/// with an unfinished older operation.
pub fn failed_lifecycle_without_cleanup(conn: &Connection, sandbox_id: &str) {
    conn.execute(
        "UPDATE sandboxes SET state = 'failed', cleanup_state = NULL WHERE id = ?1",
        [sandbox_id],
    )
    .unwrap();
}

/// [`failed_lifecycle`], with the restore columns a `restoring` row would
/// carry cleared, as the paused row it overwrites has none.
pub fn failed_lifecycle_clearing_restore_columns(conn: &Connection, sandbox_id: &str) {
    conn.execute(
        "UPDATE sandboxes
                    SET state = ?1,
                        restore_origin = CASE WHEN ?1 = 'restoring' THEN 'local' END,
                        restore_phase = CASE WHEN ?1 = 'restoring' THEN 'activation' END
                  WHERE id = ?2",
        params![SandboxState::Failed.as_str(), sandbox_id],
    )
    .unwrap();
}

/// [`failed_lifecycle`] with the reason `runtime died`.
pub fn failed_after_runtime_death(conn: &Connection, sandbox_id: &str) {
    conn.execute(
        "UPDATE sandboxes SET state = 'failed', failure_reason = 'runtime died' WHERE id = ?1",
        [sandbox_id],
    )
    .unwrap();
}

/// [`failed_lifecycle`] with the reason
/// `suspend_publish_failed_no_artifact_runtime_gone`.
pub fn failed_after_suspend_publication_failure(conn: &Connection, sandbox_id: &str) {
    conn.execute(
        "UPDATE sandboxes SET state = 'failed', failure_reason = 'suspend_publish_failed_no_artifact_runtime_gone' WHERE id = ?1",
        [sandbox_id],
    )
    .unwrap();
}

/// The `failed` row's failure reason is `reason`, as the release that wrote
/// the lifecycle recorded it beside it ([`failed_lifecycle`]).
pub fn failure_reason(conn: &Connection, sandbox_id: &str, reason: &str) {
    conn.execute(
        "UPDATE sandboxes SET failure_reason = ?1 WHERE id = ?2",
        params![reason, sandbox_id],
    )
    .unwrap();
}

/// The `failed` row keeps a runtime allocation, uid 10000 and slot 0, as the
/// release that wrote the lifecycle left it ([`failed_lifecycle`]).
pub fn failed_row_runtime_allocation(conn: &Connection, sandbox_id: &str) {
    conn.execute(
        "UPDATE sandboxes SET uid = 10000, slot = 0 WHERE id = ?1",
        params![sandbox_id],
    )
    .unwrap();
}

/// The sandbox moved to `state` while its teardown-suspend job kept running.
///
/// Releases before 3e228d42 left such jobs: their delete and quarantine
/// writers moved the row without closing the teardown. The current writers
/// close it, so the lifecycle is written without them.
pub fn lifecycle_under_running_teardown(conn: &Connection, sandbox_id: &str, state: SandboxState) {
    conn.execute(
        "UPDATE sandboxes SET state = ?1 WHERE id = ?2",
        params![state.as_str(), sandbox_id],
    )
    .unwrap();
}

/// The sandbox row was deleted while its teardown-suspend job kept running, as
/// [`lifecycle_under_running_teardown`] describes for a delete.
pub fn row_deleted_under_running_teardown(conn: &Connection, sandbox_id: &str) {
    conn.execute("DELETE FROM sandboxes WHERE id = ?1", [sandbox_id])
        .unwrap();
}

/// The sandbox's teardown suspend began before suspend-attempt identity
/// existed: no attempt artifact and no attempt time.
///
/// Stands in for that release's `begin_teardown_suspend`; this build's binds
/// the exact artifact and the admission's time.
pub fn teardown_suspend_without_attempt_identity(conn: &Connection, sandbox_id: &str) {
    conn.execute(
        "UPDATE sandboxes SET suspend_attempt_artifact_id = NULL,
                     suspend_attempt_started_at = NULL WHERE id = ?1",
        [sandbox_id],
    )
    .unwrap();
}

/// A `rolled_back` outcome for the upgrade's `attempt_id`, recorded at second 1
/// by a build from before attempt identity, which kept rollbacks per attempt.
///
/// Stands in for that build's outcome write; with finality off this build
/// records no rollback for an attempt at all.
pub fn pre_identity_rollback_outcome(
    conn: &Connection,
    operation_id: &str,
    attempt_id: &str,
    sandbox_id: &str,
) {
    conn.execute(
        "INSERT INTO sandbox_runtime_upgrade_attempt_outcomes
                 (operation_id, attempt_id, sandbox_id, outcome, failure, recorded_at)
             VALUES (?1, ?2, ?3, 'rolled_back', 'the earlier boot failed', '1')",
        params![operation_id, attempt_id, sandbox_id],
    )
    .unwrap();
}

/// The sandbox's route identity has no provenance, as migration-era metadata
/// left it.
///
/// Stands in for the route-identity writes from before provenance was
/// recorded; `update_space_api_route_identity` always records one.
pub fn route_identity_without_provenance(conn: &Connection, sandbox_id: SandboxId) {
    conn.execute(
        "UPDATE sandboxes SET space_api_route_identity_provenance = NULL WHERE id = ?1",
        [sandbox_id.to_string()],
    )
    .unwrap();
}
