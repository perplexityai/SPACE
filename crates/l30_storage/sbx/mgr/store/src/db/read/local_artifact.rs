//! One `local_artifacts` row, by identity or by snapshot name, and whether
//! anything still owns an artifact identity.

use pplx_space_snapshot_model::{LocalArtifactId, SnapshotName};

use crate::db::{Connection, LocalArtifactRow, Result};

/// The priority of this exact attempt, not a later upload of its artifact.
pub fn upload_priority(
    conn: &Connection,
    id: &pplx_space_accounts::JobId,
) -> Result<crate::db::jobs::JobPriority> {
    Ok(crate::db::jobs::JobPriority::new(conn.query_row(
        "SELECT priority FROM jobs WHERE job_id = ?1 AND kind = ?2",
        rusqlite::params![
            id,
            crate::db::snapshot_upload_jobs::SNAPSHOT_UPLOAD_JOB_KIND
        ],
        |row| row.get(0),
    )?))
}

/// How [`local_artifact`] finds its row.
#[derive(Clone, Copy, Debug)]
pub enum LocalArtifactKey<'a> {
    Id(LocalArtifactId),
    /// The sandbox's snapshot-origin artifact with this name.
    Named {
        sandbox_id: &'a str,
        snapshot_name: &'a SnapshotName,
    },
}

/// The artifact row, `None` without one; a row that does not decode fails
/// the read.
pub fn local_artifact(
    conn: &Connection,
    key: LocalArtifactKey<'_>,
) -> Result<Option<LocalArtifactRow>> {
    match key {
        LocalArtifactKey::Id(local_artifact_id) => {
            crate::db::get_local_artifact(conn, local_artifact_id)
        }
        LocalArtifactKey::Named {
            sandbox_id,
            snapshot_name,
        } => crate::db::get_named_local_artifact(conn, sandbox_id, snapshot_name),
    }
}

/// The `backup_completed_at` timestamp on a local artifact row, if stamped.
pub fn local_artifact_backup_completed_at(
    conn: &Connection,
    local_artifact_id: LocalArtifactId,
) -> Result<Option<String>> {
    use crate::db::handle::OptionalExtension;
    Ok(conn
        .query_row(
            "SELECT backup_completed_at FROM local_artifacts WHERE local_artifact_id = ?1",
            rusqlite::params![local_artifact_id.to_string()],
            |row| row.get::<_, Option<String>>(0),
        )
        .optional()?
        .flatten())
}

/// The identities of `sandbox_id`'s artifact rows whose bytes are at
/// `local_path`; more than one is a catalog conflict over those bytes.
pub fn local_artifacts_at_path(
    conn: &Connection,
    sandbox_id: &str,
    local_path: &str,
) -> Result<Vec<LocalArtifactId>> {
    crate::db::local_artifact_leases::artifacts_at_path(conn, sandbox_id, local_path)
}

/// Whether neither an artifact row nor any sandbox's current or
/// suspend-predecessor pin names `local_artifact_id`, in one statement.
/// Staging under an unowned identity is garbage.
pub fn local_artifact_unowned(
    conn: &Connection,
    local_artifact_id: LocalArtifactId,
) -> Result<bool> {
    crate::db::local_artifact_leases::gc_staging_is_unowned(conn, &local_artifact_id.to_string())
}

/// The newest upload of this immutable artifact, using the caller's held
/// connection so handoff evidence and a cleanup decision can share one lock.
pub fn local_artifact_upload(
    conn: &Connection,
    artifact: LocalArtifactId,
) -> Result<Option<pplx_space_common_jobs::Job>> {
    Ok(pplx_space_common_jobs::db::find_job_by_dedup_key(
        conn.raw(),
        crate::db::snapshot_upload_jobs::SNAPSHOT_UPLOAD_JOB_KIND,
        &crate::db::snapshot_upload_jobs::artifact_backup_dedup_key(artifact),
    )?)
}
