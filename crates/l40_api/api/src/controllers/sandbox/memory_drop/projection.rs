//! Projection of a full suspend snapshot's `metadata.json` onto a `disk` `stop`
//! artifact for offline and restore-time memory drops.

use pplx_space_artifact_model::SnapshotArtifact as SnapshotFile;
use pplx_space_content_digest::ContentHash;
use pplx_space_execution_spec::SnapshotExecutionMetadata;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_store::memory_drop::MemoryDropCandidate;
use pplx_space_snapshot_model::{
    ArtifactKind, ArtifactOrigin, LocalArtifactId, SnapshotContentHash,
};
use serde_json::Value;
use uuid::Uuid;

/// The `metadata.json` schema version projected disk artifacts write, and the
/// legacy version accepted when upload normalization already populated
/// `execution`.
const SNAPSHOT_METADATA_VERSION: u64 = 2;
const LEGACY_NORMALIZED_SNAPSHOT_METADATA_VERSION: u64 = 1;

/// The `rootfs_diff_format` that names the `rootfs.btrfs-send` object.
const ROOTFS_DIFF_FORMAT_BTRFS_SEND_V1: &str = "btrfs-send-v1";

/// Summary of a written disk artifact passed from [`super::write_disk`] through
/// [`super::CommitDisk::Copied`] to [`super::insert_disk_snapshot`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(super) struct WrittenDisk {
    pub(super) rootfs_size: Option<u64>,
    pub(super) content_hash: Option<ContentHash>,
}

/// The disk artifact's `metadata.json` and the rootfs object it describes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct DiskProjection {
    pub(super) metadata: Vec<u8>,
    pub(super) rootfs: SnapshotFile,
    pub(super) written: WrittenDisk,
}

/// Project the full artifact's `metadata.json` onto the disk artifact, the
/// way a fork projects a disk: same rootfs and environment, `disk` `stop`
/// identity, sizes of the rootfs alone when recorded, and nothing that names
/// the full artifact's node-local bundle. Fields this doesn't know are kept.
///
/// For an encrypted sandbox, the rootfs object is `cow.luks` rather than
/// `rootfs` or `rootfs.btrfs-send`, `rootfs_encryption_source` must be absent
/// (a memory drop keeps the sandbox's own key rather than re-encrypting a
/// fork's COW), and `source.content_hash` must parse as a [`ContentHash`] and
/// agree with any digest recorded on `sandboxes.content_hash` or
/// `snapshots.content_hash` so a cold boot can reconstruct the read-only
/// template origin beneath `cow.luks`. Encrypted snapshots require a positive
/// `rootfs_size_bytes`, or, for snapshots captured before `rootfs_size_bytes`
/// was recorded, a positive `size_bytes` upper bound in `metadata.json` with
/// `snapshots.size_bytes` left unset.
///
/// `Err` names why the artifact can't be projected; the drop then refuses.
pub(super) fn project_disk_metadata(
    bytes: &[u8],
    sandbox_id: SandboxId,
    candidate: &MemoryDropCandidate,
    disk_artifact_id: LocalArtifactId,
) -> Result<DiskProjection, &'static str> {
    let mut metadata: Value = serde_json::from_slice(bytes).map_err(|_| "not JSON")?;
    let object = metadata.as_object_mut().ok_or("not a JSON object")?;
    if !matches!(
        object.get("version").and_then(Value::as_u64),
        Some(SNAPSHOT_METADATA_VERSION | LEGACY_NORMALIZED_SNAPSHOT_METADATA_VERSION)
    ) {
        return Err("unsupported metadata version");
    }
    if object.get("sandbox_id").and_then(Value::as_str) != Some(sandbox_id.to_string().as_str()) {
        return Err("metadata names another sandbox");
    }
    let encrypted = match object.get("encrypted") {
        None | Some(Value::Null) => false,
        Some(Value::Bool(flag)) => *flag,
        Some(_) => return Err("invalid encryption flag"),
    };
    if encrypted != candidate.volume_encryption {
        return Err("encryption mismatch");
    }
    match object.get("rootfs_encryption_source") {
        None | Some(Value::Null) => {}
        Some(_) => return Err("foreign encryption source"),
    }
    if object.get("artifact_kind").and_then(Value::as_str) != Some(ArtifactKind::Full.as_str()) {
        return Err("not a full artifact");
    }
    let pinned = object
        .get("local_artifact_id")
        .and_then(Value::as_str)
        .and_then(|id| Uuid::parse_str(id).ok());
    if pinned != Some(candidate.pinned_artifact_id.as_uuid()) {
        return Err("metadata names another local artifact");
    }
    let (rootfs, rootfs_size, content_hash) = if encrypted {
        let raw_hash = object
            .get("source")
            .and_then(Value::as_object)
            .and_then(|source| source.get("content_hash"))
            .and_then(Value::as_str)
            .ok_or("missing template content hash")?;
        let content_hash = raw_hash
            .parse::<ContentHash>()
            .map_err(|_| "invalid template content hash")?;
        let matches_digest = |stored: Option<&str>| {
            stored.is_none_or(|raw| {
                SnapshotContentHash::from_stored(raw)
                    .artifact_digest()
                    .is_some_and(|digest| digest.content_hash() == content_hash)
            })
        };
        if !matches_digest(candidate.sandbox_content_hash.as_deref())
            || !matches_digest(candidate.snapshot_content_hash.as_deref())
        {
            return Err("template content hash mismatch");
        }
        let rootfs_size = match object.get("rootfs_size_bytes") {
            None | Some(Value::Null) => {
                object
                    .get("size_bytes")
                    .and_then(Value::as_u64)
                    .filter(|&size| size > 0)
                    .ok_or("rootfs size unknown")?;
                None
            }
            Some(value) => Some(
                value
                    .as_u64()
                    .filter(|&size| size > 0)
                    .ok_or("rootfs size unknown")?,
            ),
        };
        (
            SnapshotFile::EncryptedRootfsCow,
            rootfs_size,
            Some(content_hash),
        )
    } else {
        let diff_format = match object.get("rootfs_diff_format") {
            None | Some(Value::Null) => SnapshotFile::Rootfs,
            Some(Value::String(format)) if format == ROOTFS_DIFF_FORMAT_BTRFS_SEND_V1 => {
                SnapshotFile::RootfsBtrfsSend
            }
            Some(_) => return Err("unknown rootfs format"),
        };
        let rootfs_size = object
            .get("rootfs_size_bytes")
            .and_then(Value::as_u64)
            .ok_or("rootfs size unknown")?;
        (diff_format, Some(rootfs_size), None)
    };
    let execution: SnapshotExecutionMetadata = object
        .get("execution")
        .cloned()
        .map(serde_json::from_value)
        .ok_or("no execution metadata")?
        .map_err(|_| "invalid execution metadata")?;
    let execution = serde_json::to_value(execution.with_host_cpu(None))
        .map_err(|_| "invalid execution metadata")?;

    object.insert("version".to_string(), SNAPSHOT_METADATA_VERSION.into());
    object.insert("execution".to_string(), execution);
    if let Some(size) = rootfs_size {
        object.insert("size_bytes".to_string(), size.into());
        object.insert("rootfs_size_bytes".to_string(), size.into());
    } else {
        object.remove("rootfs_size_bytes");
    }
    object.insert(
        "artifact_kind".to_string(),
        ArtifactKind::Disk.as_str().into(),
    );
    object.insert(
        "artifact_origin".to_string(),
        ArtifactOrigin::Stop.as_str().into(),
    );
    object.insert(
        "local_artifact_id".to_string(),
        disk_artifact_id.to_string().into(),
    );
    // The disk has the stream or COW, never a foreign key or the full
    // artifact's node-local bundle.
    if encrypted {
        object.remove("rootfs_diff_format");
    }
    object.remove("rootfs_encryption_source");
    object.remove("rootfs_send_source_id");
    object.remove("artifact_snapshot_name");
    let metadata = serde_json::to_vec_pretty(&metadata).map_err(|_| "unserializable")?;
    Ok(DiskProjection {
        metadata,
        rootfs,
        written: WrittenDisk {
            rootfs_size,
            content_hash,
        },
    })
}
