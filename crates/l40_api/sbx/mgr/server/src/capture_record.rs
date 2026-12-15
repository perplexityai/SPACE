//! An execution-fenced suspend capture's record of the execution that took it.
//!
//! A backup requested again by local artifact id registers under the
//! execution generation whose suspend captured the artifact, so the
//! control plane's fence refuses the capture of an execution it superseded
//! for as long as the bytes are on the node. The record is a file of its own
//! in the capture's directory, beside the artifact's files, and names the
//! capture's local artifact id: a reader asking about any other artifact
//! (another identity adopting the directory, or bytes a restore pulled into
//! it) finds no record.
//!
//! It isn't part of the snapshot metadata. That sidecar is uploaded with the
//! snapshot and copied into the metadata of artifacts derived from it, so a
//! restore or a fork elsewhere would inherit an execution that isn't its own.
//! This file is in no upload's artifact list. Nor is it in the node's
//! database, so a sandbox manager rolled back to a release without it opens
//! that database unchanged and ignores the file.
//!
//! Only a record the suspend wrote as it published the capture
//! orders captures ([`read_capture_order`]). Startup recovery also writes
//! records, from the teardown it finds active, and the capture it finds can be
//! an earlier execution's still in the canonical directory: its record fences
//! re-requests as before but orders nothing, unless it finds the capturing
//! suspend's own record naming that generation. Recovery also keeps a
//! superseded capture's original fence even if a different teardown is active.
//! Neither orders any record written before writers were told apart.

use std::path::Path;

use pplx_space_sandbox_model::ExecutionGeneration;
use pplx_space_snapshot_model::LocalArtifactId;

/// The record's file name in the capture's directory.
pub(crate) const CAPTURE_RECORD_FILENAME: &str = "capture.json";

/// Who wrote a record, which decides whether it may order captures.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RecordWriter {
    /// The suspend that took the capture, as it publishes it.
    CapturingTeardown,
    /// Startup recovery, naming the generation of the teardown it found
    /// active, which needn't be the one that took the capture.
    Recovery,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct CaptureRecord {
    local_artifact_id: LocalArtifactId,
    execution_generation: ExecutionGeneration,
    /// Written by the capturing suspend. Absent in every record recovery
    /// writes, and in every record written before the field existed.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    written_at_capture: bool,
    /// A generation-specific refusal is a reason to keep these bytes, never
    /// authority to discard them. Older readers still see their original fence.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    registration_superseded: bool,
}

/// Record `execution_generation` as the execution whose suspend
/// captured `local_artifact_id` in `artifact_dir`, replacing the file durably.
/// Recovery cannot strengthen a capture-time record or relabel a refusal.
pub(crate) fn write(
    artifact_dir: &Path,
    local_artifact_id: LocalArtifactId,
    execution_generation: ExecutionGeneration,
    writer: RecordWriter,
) -> std::io::Result<()> {
    // A record that can't be read keeps nothing, and is replaced as before.
    if writer == RecordWriter::Recovery
        && let Ok(Some(record)) = read_record(artifact_dir, local_artifact_id)
        && record.written_at_capture
        && (record.execution_generation == execution_generation || record.registration_superseded)
    {
        return Ok(());
    }
    persist(
        artifact_dir,
        &CaptureRecord {
            local_artifact_id,
            execution_generation,
            written_at_capture: writer == RecordWriter::CapturingTeardown,
            registration_superseded: false,
        },
    )
}

/// Called under the publication lock. Never attach a refusal to a recovered
/// identity, another generation, or bytes that replaced this capture.
pub(crate) fn mark_superseded(
    dir: &Path,
    artifact: LocalArtifactId,
    generation: ExecutionGeneration,
) -> std::io::Result<()> {
    let Some(mut record) = read_record(dir, artifact)?
        .filter(|r| r.written_at_capture && r.execution_generation == generation)
    else {
        return Err(std::io::Error::other("superseded capture identity changed"));
    };
    record.registration_superseded = true;
    persist(dir, &record)
}

pub(crate) fn superseded_generation(
    dir: &Path,
    artifact: LocalArtifactId,
) -> std::io::Result<Option<ExecutionGeneration>> {
    Ok(read_record(dir, artifact)?
        .filter(|r| r.written_at_capture && r.registration_superseded)
        .map(|r| r.execution_generation))
}

fn persist(artifact_dir: &Path, record: &CaptureRecord) -> std::io::Result<()> {
    let bytes = serde_json::to_vec(record)
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))?;
    crate::snapshot_upload::replace_file_durably(
        artifact_dir,
        ".capture.json.tmp",
        CAPTURE_RECORD_FILENAME,
        &bytes,
    )
}

/// The execution generation recorded for `local_artifact_id` in
/// `artifact_dir`. `None` when there's no record, or it names another
/// artifact: one a fenced suspend didn't capture, or a capture from before
/// the record existed. A record that can't be parsed is `InvalidData`.
pub(crate) fn read(
    artifact_dir: &Path,
    local_artifact_id: LocalArtifactId,
) -> std::io::Result<Option<ExecutionGeneration>> {
    Ok(read_record(artifact_dir, local_artifact_id)?.map(|record| record.execution_generation))
}

/// The execution generation that took `local_artifact_id`, as only the
/// capturing suspend's own record shows it, for ordering captures. `None`
/// for a record recovery wrote or one older than the distinction, as for no
/// record at all.
pub(crate) fn read_capture_order(
    artifact_dir: &Path,
    local_artifact_id: LocalArtifactId,
) -> std::io::Result<Option<ExecutionGeneration>> {
    Ok(read_record(artifact_dir, local_artifact_id)?
        .filter(|record| record.written_at_capture)
        .map(|record| record.execution_generation))
}

fn read_record(
    artifact_dir: &Path,
    local_artifact_id: LocalArtifactId,
) -> std::io::Result<Option<CaptureRecord>> {
    let bytes = match std::fs::read(artifact_dir.join(CAPTURE_RECORD_FILENAME)) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    let record: CaptureRecord = serde_json::from_slice(&bytes)
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error))?;
    Ok((record.local_artifact_id == local_artifact_id).then_some(record))
}

#[cfg(test)]
mod tests;
