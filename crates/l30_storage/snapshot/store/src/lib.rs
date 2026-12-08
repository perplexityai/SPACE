#![doc = include_str!("../README.md")]

use std::str::FromStr;
use std::sync::LazyLock;

use jiff::Timestamp;
use pplx_space_accounts::{NodeId, OrgId};
use pplx_space_artifact_model::ExactStorageUri;
use pplx_space_artifact_model::{
    SnapshotArtifact as SnapshotArtifactFile, SnapshotArtifactParseError,
};
use pplx_space_content_digest::{Digest, DigestParseError};
use pplx_space_execution_spec::SnapshotExecutionMetadata;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::{ExecutionGeneration, ExecutionGenerationParseError, SandboxId};
use pplx_space_snapshot_model::{
    ArtifactKind, ArtifactKindParseError, ArtifactOrigin, ArtifactOriginParseError,
    LocalArtifactId, SnapshotContentHash, SnapshotId, SnapshotKind, SnapshotKindParseError,
    SnapshotName, SnapshotParseError, SnapshotState, SnapshotStateParseError,
};
use pplx_space_sql_locator::sql;
use pplx_space_template_model::{TemplateName, TemplateParseError};
use sqlx::FromRow;
use sqlx::types::Json;
use time::OffsetDateTime;
use uuid::Uuid;

pub mod attempt;
pub mod checkpoint;
pub mod claimed;
pub mod disk_artifact;
pub mod environment;
pub mod fork_source;
pub mod listing;
pub mod lost;
pub mod objects;
pub mod orphan_locations;
mod placement;
pub mod public;
pub mod quarantine_recovery;
pub mod retention;
pub mod storage_location;
pub mod upload;
pub use orphan_locations::StagedLocation;
pub use placement::{SnapshotStoragePlacement, storage_placements};

/// Reading a snapshot catalog row failed.
#[derive(Debug, thiserror::Error)]
pub enum GetSnapshotError {
    #[error(transparent)]
    Database(#[from] DbError),

    #[error("snapshot {snapshot_id} has an invalid kind")]
    InvalidKind {
        snapshot_id: SnapshotId,
        #[source]
        source: SnapshotKindParseError,
    },

    #[error("snapshot {snapshot_id} has an invalid state")]
    InvalidState {
        snapshot_id: SnapshotId,
        #[source]
        source: SnapshotStateParseError,
    },

    #[error("snapshot {snapshot_id} has an invalid artifact kind")]
    InvalidArtifactKind {
        snapshot_id: SnapshotId,
        #[source]
        source: ArtifactKindParseError,
    },

    #[error("snapshot {snapshot_id} has an invalid artifact origin")]
    InvalidArtifactOrigin {
        snapshot_id: SnapshotId,
        #[source]
        source: ArtifactOriginParseError,
    },

    #[error("snapshot {snapshot_id} has an invalid artifact snapshot name")]
    InvalidArtifactSnapshotName {
        snapshot_id: SnapshotId,
        #[source]
        source: SnapshotParseError,
    },

    #[error("snapshot {snapshot_id} has an invalid template name")]
    InvalidTemplateName {
        snapshot_id: SnapshotId,
        #[source]
        source: TemplateParseError,
    },

    #[error("snapshot {snapshot_id} has an inconsistent artifact identity")]
    InvalidArtifactIdentity { snapshot_id: SnapshotId },

    #[error("snapshot {snapshot_id} has invalid execution metadata")]
    InvalidExecutionMetadata {
        snapshot_id: SnapshotId,
        #[source]
        source: serde_json::Error,
    },

    #[error("snapshot {snapshot_id} has an invalid execution generation")]
    InvalidGeneration {
        snapshot_id: SnapshotId,
        #[source]
        source: ExecutionGenerationParseError,
    },

    #[error("snapshot {snapshot_id} has an invalid {column} timestamp")]
    InvalidTimestamp {
        snapshot_id: SnapshotId,
        column: &'static str,
        #[source]
        source: jiff::Error,
    },

    #[error("snapshot {snapshot_id} has an inconsistent storage location row")]
    InvalidStorageLocation { snapshot_id: SnapshotId },
}

/// Inserting a snapshot catalog aggregate failed.
#[derive(Debug, thiserror::Error)]
pub enum InsertSnapshotError {
    #[error(transparent)]
    Database(#[from] DbError),

    #[error("failed to load snapshot {snapshot_id} after insert")]
    Load {
        snapshot_id: SnapshotId,
        #[source]
        source: GetSnapshotError,
    },

    #[error("snapshot {snapshot_id} disappeared after insert")]
    Missing { snapshot_id: SnapshotId },

    #[error("snapshot {snapshot_id} already exists with a different identity")]
    IdentityConflict { snapshot_id: SnapshotId },

    #[error("snapshot {snapshot_id} already exists with a different storage location")]
    StorageLocationConflict { snapshot_id: SnapshotId },

    #[error("snapshot {snapshot_id} has no storage location after insert")]
    MissingStorageLocation { snapshot_id: SnapshotId },

    #[error("snapshot {snapshot_id} storage location is already queued for orphan sweeping")]
    LocationOrphaned { snapshot_id: SnapshotId },

    #[error("snapshot {snapshot_id} has a timestamp Postgres can't store")]
    UnrepresentableTimestamp { snapshot_id: SnapshotId },
}

/// Values required to insert one snapshot and its durable storage location.
///
/// Database-generated identity and timestamps for the location row remain
/// private to the store. The duplicated scalar execution columns are derived
/// from [`SnapshotExecutionMetadata`] rather than accepted as separate inputs.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NewSnapshot {
    id: SnapshotId,
    sandbox_id: SandboxId,
    kind: SnapshotKind,
    state: SnapshotState,
    source_node_id: Option<NodeId>,
    vcpu: Option<i32>,
    memory_mib: Option<i32>,
    size_bytes: Option<i64>,
    template_id: Option<TemplateName>,
    content_hash: Option<SnapshotContentHash>,
    org_id: OrgId,
    artifact: Option<SnapshotArtifact>,
    execution_metadata: Option<SnapshotExecutionMetadata>,
    generation: Option<ExecutionGeneration>,
    written_off_node: bool,
    staged_location: Option<StagedLocation>,
    timestamp: Option<Timestamp>,
    storage_uri: ExactStorageUri,
}

impl NewSnapshot {
    /// Construct the required snapshot and storage-location identity.
    pub fn new(
        id: SnapshotId,
        sandbox_id: SandboxId,
        kind: SnapshotKind,
        state: SnapshotState,
        org_id: OrgId,
        storage_uri: ExactStorageUri,
    ) -> Self {
        Self {
            id,
            sandbox_id,
            kind,
            state,
            source_node_id: None,
            vcpu: None,
            memory_mib: None,
            size_bytes: None,
            template_id: None,
            content_hash: None,
            org_id,
            artifact: None,
            execution_metadata: None,
            generation: None,
            written_off_node: false,
            staged_location: None,
            timestamp: None,
            storage_uri,
        }
    }

    /// Set the node from which the snapshot bytes are uploaded.
    pub fn with_source_node_id(mut self, source_node_id: Option<NodeId>) -> Self {
        self.source_node_id = source_node_id;
        self
    }

    /// Set the captured VM compute shape.
    pub fn with_resources(mut self, vcpu: Option<i32>, memory_mib: Option<i32>) -> Self {
        self.vcpu = vcpu;
        self.memory_mib = memory_mib;
        self
    }

    /// Set the captured snapshot size.
    pub fn with_size_bytes(mut self, size_bytes: Option<i64>) -> Self {
        self.size_bytes = size_bytes;
        self
    }

    /// Set the template identity captured with the snapshot.
    pub fn with_template(
        mut self,
        template_id: Option<TemplateName>,
        content_hash: Option<SnapshotContentHash>,
    ) -> Self {
        self.template_id = template_id;
        self.content_hash = content_hash;
        self
    }

    /// Set artifact-backup identity for a snapshot backed by a local artifact.
    pub fn with_artifact(mut self, artifact: SnapshotArtifact) -> Self {
        self.artifact = Some(artifact);
        self
    }

    /// Set the canonical persisted execution environment.
    pub fn with_execution_metadata(
        mut self,
        execution_metadata: SnapshotExecutionMetadata,
    ) -> Self {
        self.execution_metadata = Some(execution_metadata);
        self
    }

    /// Set the generation of the execution that captured the bytes, which
    /// orders this capture against the sandbox's others. An earlier backup
    /// of the same artifact that recorded one takes precedence (see
    /// [`insert`]).
    pub fn with_generation(mut self, generation: Option<ExecutionGeneration>) -> Self {
        self.generation = generation;
        self
    }

    /// Mark a disk artifact the control plane wrote after the sandbox's node
    /// was gone (`snapshots.written_off_node`). Only the memory drop
    /// (`pplx_space_sandbox_store::memory_drop`) sets it: no node holds a
    /// local copy of such a disk, so a restore must fetch it from its URI.
    pub fn written_off_node(mut self) -> Self {
        self.written_off_node = true;
        self
    }

    /// Require [`insert`] to adopt the pre-staged unowned location `stage` at `id = snapshot.id`
    /// ([`orphan_locations::stage_unowned_location`]), failing closed with
    /// [`InsertSnapshotError::LocationOrphaned`] if orphaned, swept, or superseded.
    pub fn with_staged_location(mut self, stage: StagedLocation) -> Self {
        self.staged_location = Some(stage);
        self
    }

    /// Stamp the row's `timestamp` with `timestamp` instead of the insert
    /// time. Only the memory drop sets it: its disk takes the timestamp of
    /// the full snapshot it was copied from, so the drop moves no clock.
    pub fn with_timestamp(mut self, timestamp: Timestamp) -> Self {
        self.timestamp = Some(timestamp);
        self
    }
}

/// The common read model for one durable `snapshots` row.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SnapshotRecord {
    id: SnapshotId,
    sandbox_id: SandboxId,
    kind: SnapshotKind,
    state: SnapshotState,
    timestamp: Timestamp,
    source_node_id: Option<NodeId>,
    label: Option<String>,
    retention_tier: Option<String>,
    vcpu: Option<i32>,
    memory_mib: Option<i32>,
    size_bytes: Option<i64>,
    template_id: Option<TemplateName>,
    content_hash: Option<SnapshotContentHash>,
    org_id: Option<OrgId>,
    failure_reason: Option<String>,
    last_attempt_at: Option<Timestamp>,
    artifact: Option<SnapshotArtifact>,
    execution_metadata: Option<SnapshotExecutionMetadata>,
    generation: Option<ExecutionGeneration>,
    written_off_node: bool,
    storage_location: Option<SnapshotStorageLocationRecord>,
}

impl SnapshotRecord {
    pub const fn id(&self) -> SnapshotId {
        self.id
    }

    pub const fn sandbox_id(&self) -> SandboxId {
        self.sandbox_id
    }

    pub const fn kind(&self) -> SnapshotKind {
        self.kind
    }

    pub const fn state(&self) -> SnapshotState {
        self.state
    }

    pub const fn timestamp(&self) -> Timestamp {
        self.timestamp
    }

    pub const fn source_node_id(&self) -> Option<NodeId> {
        self.source_node_id
    }

    /// Whether the memory drop wrote this snapshot after its node was gone
    /// (`snapshots.written_off_node`).
    pub const fn is_written_off_node(&self) -> bool {
        self.written_off_node
    }

    pub fn label(&self) -> Option<&str> {
        self.label.as_deref()
    }

    pub fn retention_tier(&self) -> Option<&str> {
        self.retention_tier.as_deref()
    }

    pub const fn vcpu(&self) -> Option<i32> {
        self.vcpu
    }

    pub const fn memory_mib(&self) -> Option<i32> {
        self.memory_mib
    }

    pub const fn size_bytes(&self) -> Option<i64> {
        self.size_bytes
    }

    pub const fn template_id(&self) -> Option<&TemplateName> {
        self.template_id.as_ref()
    }

    pub const fn content_hash(&self) -> Option<&SnapshotContentHash> {
        self.content_hash.as_ref()
    }

    pub const fn org_id(&self) -> Option<OrgId> {
        self.org_id
    }

    pub fn failure_reason(&self) -> Option<&str> {
        self.failure_reason.as_deref()
    }

    pub const fn last_attempt_at(&self) -> Option<Timestamp> {
        self.last_attempt_at
    }

    pub const fn artifact(&self) -> Option<&SnapshotArtifact> {
        self.artifact.as_ref()
    }

    pub const fn execution_metadata(&self) -> Option<&SnapshotExecutionMetadata> {
        self.execution_metadata.as_ref()
    }

    pub const fn generation(&self) -> Option<ExecutionGeneration> {
        self.generation
    }

    pub const fn storage_location(&self) -> Option<&SnapshotStorageLocationRecord> {
        self.storage_location.as_ref()
    }

    /// A full snapshot without artifact-backup identity is a suspend snapshot.
    pub const fn is_suspend_snapshot(&self) -> bool {
        matches!(self.kind, SnapshotKind::Full) && self.artifact.is_none()
    }
}

/// The linked base `snapshot_storage_locations` row for a snapshot.
///
/// The base `storage_connection_string` is stored verbatim. It is not a
/// resolved URI: when an encrypted-fields sidecar exists, this value is only a
/// non-secret stand-in and the encrypted sidecar remains the source of truth.
/// Orphan rows have `snapshot_id = NULL`, cannot join to an owning snapshot,
/// and are therefore intentionally unreachable through [`get`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SnapshotStorageLocationRecord {
    id: Uuid,
    snapshot_id: SnapshotId,
    storage_connection_string: String,
    created_at: Timestamp,
    org_id: Option<OrgId>,
    orphaned_at: Option<Timestamp>,
}

impl SnapshotStorageLocationRecord {
    pub const fn id(&self) -> Uuid {
        self.id
    }

    pub const fn snapshot_id(&self) -> SnapshotId {
        self.snapshot_id
    }

    /// The verbatim base-table value, which may be an encrypted-row stand-in.
    pub fn storage_connection_string(&self) -> &str {
        &self.storage_connection_string
    }

    pub const fn created_at(&self) -> Timestamp {
        self.created_at
    }

    pub const fn org_id(&self) -> Option<OrgId> {
        self.org_id
    }

    pub const fn orphaned_at(&self) -> Option<Timestamp> {
        self.orphaned_at
    }
}

/// Typed artifact-backup identity attached to a snapshot record.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SnapshotArtifact {
    local_artifact_id: Option<LocalArtifactId>,
    kind: ArtifactKind,
    origin: ArtifactOrigin,
    snapshot_name: Option<SnapshotName>,
}

/// A snapshot artifact identity violated the catalog schema contract.
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum SnapshotArtifactIdentityError {
    #[error("snapshot origin requires a snapshot name")]
    MissingSnapshotName,

    #[error("snapshot name is only valid for snapshot origin")]
    UnexpectedSnapshotName,

    #[error("artifact origin requires a local artifact ID unless it is fork")]
    MissingLocalArtifactId,
}

impl SnapshotArtifact {
    /// Construct a schema-valid artifact identity.
    pub fn new(
        local_artifact_id: Option<LocalArtifactId>,
        kind: ArtifactKind,
        origin: ArtifactOrigin,
        snapshot_name: Option<SnapshotName>,
    ) -> Result<Self, SnapshotArtifactIdentityError> {
        match (origin, snapshot_name.is_some()) {
            (ArtifactOrigin::Snapshot, false) => {
                return Err(SnapshotArtifactIdentityError::MissingSnapshotName);
            }
            (ArtifactOrigin::Snapshot, true) | (_, false) => {}
            (_, true) => return Err(SnapshotArtifactIdentityError::UnexpectedSnapshotName),
        }
        if local_artifact_id.is_none() && origin != ArtifactOrigin::Fork {
            return Err(SnapshotArtifactIdentityError::MissingLocalArtifactId);
        }
        Ok(Self {
            local_artifact_id,
            kind,
            origin,
            snapshot_name,
        })
    }

    pub const fn local_artifact_id(&self) -> Option<LocalArtifactId> {
        self.local_artifact_id
    }

    pub const fn kind(&self) -> ArtifactKind {
        self.kind
    }

    pub const fn origin(&self) -> ArtifactOrigin {
        self.origin
    }

    pub const fn snapshot_name(&self) -> Option<&SnapshotName> {
        self.snapshot_name.as_ref()
    }
}

#[derive(Debug, FromRow)]
struct SnapshotRow {
    id: SnapshotId,
    sandbox_id: SandboxId,
    snapshot_kind: String,
    state: String,
    timestamp: OffsetDateTime,
    source_node_id: Option<NodeId>,
    label: Option<String>,
    retention_tier: Option<String>,
    vcpu: Option<i32>,
    memory_mib: Option<i32>,
    size_bytes: Option<i64>,
    template_id: Option<String>,
    content_hash: Option<String>,
    org_id: Option<OrgId>,
    failure_reason: Option<String>,
    last_attempt_at: Option<OffsetDateTime>,
    local_artifact_id: Option<LocalArtifactId>,
    artifact_kind: Option<String>,
    artifact_origin: Option<String>,
    artifact_snapshot_name: Option<String>,
    execution_metadata: Option<Json<serde_json::Value>>,
    generation: Option<i64>,
    written_off_node: bool,
    storage_location_id: Option<Uuid>,
    storage_location_snapshot_id: Option<SnapshotId>,
    storage_connection_string: Option<String>,
    storage_location_created_at: Option<OffsetDateTime>,
    storage_location_org_id: Option<OrgId>,
    storage_location_orphaned_at: Option<OffsetDateTime>,
}

/// Deleting a snapshot catalog aggregate failed.
#[derive(Debug, thiserror::Error)]
pub enum DeleteSnapshotCatalogError {
    #[error(transparent)]
    Database(#[from] DbError),
}

/// Migration scaffolding for callers whose surrounding workflow still uses
/// `sqlx::Error`. This conversion stays lossless while the store error has one
/// transparent variant.
impl From<DeleteSnapshotCatalogError> for sqlx::Error {
    fn from(error: DeleteSnapshotCatalogError) -> Self {
        match error {
            DeleteSnapshotCatalogError::Database(source) => source.into(),
        }
    }
}

/// Delete one snapshot and its optional storage location from the durable catalog.
///
/// This is unguarded catalog CRUD. It does not delete bytes from S3 or another
/// storage backend. The caller owns authorization and row locks; requiring its
/// open transaction keeps the child-before-parent deletion atomic with those
/// workflow checks. Returns `false` when the snapshot did not exist.
///
/// The caller must pass its open transaction.
pub async fn delete_snapshot_catalog<C>(
    tx: &mut C,
    snapshot_id: SnapshotId,
) -> Result<bool, DeleteSnapshotCatalogError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    // The catalog contract permits at most one row. Keep the predicate-based
    // delete defensive so legacy corruption cannot strand the parent row.
    sqlx::query(sql!(
        "DELETE FROM snapshot_storage_locations WHERE snapshot_id = $1"
    ))
    .bind(snapshot_id.as_uuid())
    .execute((&mut *tx).into_sqlx())
    .await
    .map_err(DbError::from)?;
    let result = sqlx::query(sql!("DELETE FROM snapshots WHERE id = $1"))
        .bind(snapshot_id.as_uuid())
        .execute((&mut *tx).into_sqlx())
        .await
        .map_err(DbError::from)?;
    Ok(result.rows_affected() == 1)
}

/// Content digest of one artifact file in a snapshot attempt, as reported by
/// the node that uploaded it. Restore compares the bytes it pulls against this
/// instead of trusting the object store.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SnapshotArtifactDigest {
    pub artifact: SnapshotArtifactFile,
    pub digest: Digest,
    pub size_bytes: u64,
}

/// Recording artifact digests failed.
#[derive(Debug, thiserror::Error)]
pub enum RecordArtifactDigestsError {
    #[error(transparent)]
    Database(#[from] DbError),

    #[error("snapshot {snapshot_id} already records a different digest for {artifact}")]
    Conflict {
        snapshot_id: SnapshotId,
        artifact: SnapshotArtifactFile,
    },

    #[error("snapshot {snapshot_id} reports a size for {artifact} beyond the catalog range")]
    SizeOutOfRange {
        snapshot_id: SnapshotId,
        artifact: SnapshotArtifactFile,
    },
}

/// Reading artifact digests failed.
#[derive(Debug, thiserror::Error)]
pub enum GetArtifactDigestsError {
    #[error(transparent)]
    Database(#[from] DbError),

    #[error("snapshot {snapshot_id} records an unknown artifact")]
    InvalidArtifact {
        snapshot_id: SnapshotId,
        #[source]
        source: SnapshotArtifactParseError,
    },

    #[error("snapshot {snapshot_id} records an invalid digest for {artifact}")]
    InvalidDigest {
        snapshot_id: SnapshotId,
        artifact: SnapshotArtifactFile,
        #[source]
        source: DigestParseError,
    },

    #[error("snapshot {snapshot_id} records a negative size for {artifact}")]
    InvalidSize {
        snapshot_id: SnapshotId,
        artifact: SnapshotArtifactFile,
    },
}

/// Record the digests the uploading node reported for `snapshot_id`.
///
/// Digests are write-once: a replay that repeats them is a no-op and one that
/// disagrees is refused, so a later finalize cannot swap what restore verifies.
///
/// The caller must pass its open transaction.
pub async fn record_artifact_digests<C>(
    tx: &mut C,
    snapshot_id: SnapshotId,
    digests: &[SnapshotArtifactDigest],
) -> Result<(), RecordArtifactDigestsError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    for entry in digests {
        let size_bytes = i64::try_from(entry.size_bytes).map_err(|_| {
            RecordArtifactDigestsError::SizeOutOfRange {
                snapshot_id,
                artifact: entry.artifact,
            }
        })?;
        // The no-op update keeps an identical replay at one affected row while
        // a differing one touches nothing.
        let result = sqlx::query(sql!(
            "INSERT INTO snapshot_artifact_digests
                 (snapshot_id, artifact, digest, size_bytes)
             VALUES ($1, $2, $3, $4)
             ON CONFLICT (snapshot_id, artifact) DO UPDATE
                 SET digest = EXCLUDED.digest
               WHERE snapshot_artifact_digests.digest = EXCLUDED.digest
                 AND snapshot_artifact_digests.size_bytes = EXCLUDED.size_bytes"
        ))
        .bind(snapshot_id.as_uuid())
        .bind(entry.artifact.file_name())
        .bind(entry.digest.to_string())
        .bind(size_bytes)
        .execute((&mut *tx).into_sqlx())
        .await
        .map_err(DbError::from)?;
        if result.rows_affected() != 1 {
            return Err(RecordArtifactDigestsError::Conflict {
                snapshot_id,
                artifact: entry.artifact,
            });
        }
    }
    Ok(())
}

/// The digests recorded for `snapshot_id`, ordered by artifact file name.
/// Empty for attempts finalized before digests were recorded.
pub async fn artifact_digests(
    executor: impl Executor<'_>,
    snapshot_id: SnapshotId,
) -> Result<Vec<SnapshotArtifactDigest>, GetArtifactDigestsError> {
    let rows: Vec<(String, String, i64)> = sqlx::query_as(sql!(
        "SELECT artifact, digest, size_bytes
         FROM snapshot_artifact_digests
         WHERE snapshot_id = $1
         ORDER BY artifact"
    ))
    .bind(snapshot_id.as_uuid())
    .fetch_all(executor.into_sqlx())
    .await
    .map_err(DbError::from)?;

    rows.into_iter()
        .map(|(artifact, digest, size_bytes)| {
            let artifact = SnapshotArtifactFile::from_str(&artifact).map_err(|source| {
                GetArtifactDigestsError::InvalidArtifact {
                    snapshot_id,
                    source,
                }
            })?;
            let digest = Digest::from_str(&digest).map_err(|source| {
                GetArtifactDigestsError::InvalidDigest {
                    snapshot_id,
                    artifact,
                    source,
                }
            })?;
            let size_bytes =
                u64::try_from(size_bytes).map_err(|_| GetArtifactDigestsError::InvalidSize {
                    snapshot_id,
                    artifact,
                })?;
            Ok(SnapshotArtifactDigest {
                artifact,
                digest,
                size_bytes,
            })
        })
        .collect()
}

/// Reading a ready artifact's storage location failed. A malformed stored
/// row surfaces as a `DbError` decode failure, like every other typed
/// column.
#[derive(Debug, thiserror::Error)]
pub enum ReadyArtifactLocationError {
    #[error(transparent)]
    Database(#[from] DbError),
}

/// Where a `ready` snapshot's bytes live, as a restoring node needs it: the
/// catalog row, the storage connection string of its location, and the byte
/// count the upload reported.
#[derive(Clone, Debug, Eq, PartialEq, FromRow)]
pub struct ReadyArtifactLocation {
    pub snapshot_id: SnapshotId,
    pub storage_connection_string: String,
    pub size_bytes: Option<i64>,
}

/// The newest `ready` suspend snapshot of `sandbox_id`, when that sandbox is
/// placed on one of `node_ids`: active there, or the target of a pending
/// migration or restore. A sandbox placed elsewhere reads as absent, not as
/// an error: the caller is a node asking about its own set.
///
/// `timestamp` is the row's immutable creation time, so the newest row is the
/// suspend attempt that started most recently and reached `ready`. Rows in
/// `creating`, `failed` or `deleting` are invisible, which keeps a mid-flight
/// upload, or a row claimed for prune, out of restore.
pub async fn latest_ready_suspend_location_placed_on(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    node_ids: &[NodeId],
) -> Result<Option<ReadyArtifactLocation>, ReadyArtifactLocationError> {
    let row = sqlx::query_as::<_, ReadyArtifactLocation>(sql!(
        "SELECT s.id AS snapshot_id,
                ssl.storage_connection_string,
                s.size_bytes
         FROM snapshots s
         JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = s.id
         JOIN sandboxes sb ON sb.id = s.sandbox_id
         WHERE s.sandbox_id = $1
           AND (sb.active_node_id = ANY($2) OR sb.target_node_id = ANY($2))
           AND s.type = 'full'
           AND (s.artifact_origin IS NULL OR s.artifact_origin = 'suspend')
           AND s.state = 'ready'
         ORDER BY s.timestamp DESC
         LIMIT 1"
    ))
    .bind(sandbox_id)
    .bind(node_ids)
    .fetch_optional(executor.into_sqlx())
    .await
    .map_err(DbError::from)?;
    Ok(row)
}

/// The newest `ready` backup of the exact local artifact
/// (`sandbox_id`, `local_artifact_id`, `artifact_kind`), when that sandbox is
/// placed on one of `node_ids`. Same placement and absence semantics as
/// [`latest_ready_suspend_location_placed_on`].
pub async fn ready_backup_location_placed_on(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    local_artifact_id: LocalArtifactId,
    artifact_kind: ArtifactKind,
    node_ids: &[NodeId],
) -> Result<Option<ReadyArtifactLocation>, ReadyArtifactLocationError> {
    let row = sqlx::query_as::<_, ReadyArtifactLocation>(sql!(
        "SELECT s.id AS snapshot_id,
                ssl.storage_connection_string,
                s.size_bytes
         FROM snapshots s
         JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = s.id
         JOIN sandboxes sb ON sb.id = s.sandbox_id
         WHERE s.sandbox_id = $1
           AND (sb.active_node_id = ANY($4) OR sb.target_node_id = ANY($4))
           AND s.local_artifact_id = $2
           AND s.artifact_kind = $3
           AND s.state = 'ready'
         ORDER BY s.timestamp DESC
         LIMIT 1"
    ))
    .bind(sandbox_id)
    .bind(local_artifact_id.as_uuid())
    .bind(artifact_kind.as_str())
    .bind(node_ids)
    .fetch_optional(executor.into_sqlx())
    .await
    .map_err(DbError::from)?;
    Ok(row)
}

#[derive(Debug, thiserror::Error)]
pub enum CheckBackupError {
    #[error(transparent)]
    Database(#[from] DbError),
}

/// Whether these exact immutable bytes have a usable ready backup. This is
/// placement-independent so a former hosting node can release its local copy;
/// it discloses neither the backup identity nor its storage credentials.
pub async fn artifact_backup_ready(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    local_artifact_id: LocalArtifactId,
    artifact_kind: ArtifactKind,
) -> Result<bool, CheckBackupError> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT EXISTS (
             SELECT 1
             FROM snapshots s
             JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = s.id
             WHERE s.sandbox_id = $1
               AND s.local_artifact_id = $2
               AND s.artifact_kind = $3
               AND s.state = 'ready'
               AND ssl.orphaned_at IS NULL
         )"
    ))
    .bind(sandbox_id)
    .bind(local_artifact_id.as_uuid())
    .bind(artifact_kind.as_str())
    .fetch_one(executor.into_sqlx())
    .await
    .map_err(DbError::from)?)
}

/// Whether `later`'s ready backup was captured by a later execution of
/// `sandbox_id` than `earlier`'s: the least capture generation `later`'s ready,
/// non-orphaned backups record is greater than the greatest `earlier`'s do.
/// Executions' generations only grow, so this orders the two captures
/// whatever the clocks of the nodes that took them, or the order their backups
/// registered in. `false` when either artifact has no such backup recording a
/// generation.
pub async fn artifact_captured_after(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    later: (LocalArtifactId, ArtifactKind),
    earlier: (LocalArtifactId, ArtifactKind),
) -> Result<bool, CheckBackupError> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT COALESCE((
             SELECT MIN(s.generation)
             FROM snapshots s
             JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = s.id
             WHERE s.sandbox_id = $1
               AND s.local_artifact_id = $2
               AND s.artifact_kind = $3
               AND s.state = 'ready'
               AND ssl.orphaned_at IS NULL
         ) > (
             SELECT MAX(s.generation)
             FROM snapshots s
             JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = s.id
             WHERE s.sandbox_id = $1
               AND s.local_artifact_id = $4
               AND s.artifact_kind = $5
               AND s.state = 'ready'
               AND ssl.orphaned_at IS NULL
         ), FALSE)"
    ))
    .bind(sandbox_id)
    .bind(later.0.as_uuid())
    .bind(later.1.as_str())
    .bind(earlier.0.as_uuid())
    .bind(earlier.1.as_str())
    .fetch_one(executor.into_sqlx())
    .await
    .map_err(DbError::from)?)
}

#[derive(Debug, thiserror::Error)]
pub enum CheckArtifactRegistrationError {
    #[error(transparent)]
    Database(#[from] DbError),
}

/// Whether an attempt other than `except` already registered the local
/// artifact `local_artifact_id` of `sandbox_id`, in any state: some other
/// committed attempt for these bytes was admitted, fenced or not. Only as durable as that
/// row: once retention deletes it, this answers `false`.
pub async fn artifact_registered_by_another_attempt(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    local_artifact_id: LocalArtifactId,
    except: SnapshotId,
) -> Result<bool, CheckArtifactRegistrationError> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT EXISTS (
             SELECT 1
             FROM snapshots
             WHERE sandbox_id = $1
               AND local_artifact_id = $2
               AND id <> $3
         )"
    ))
    .bind(sandbox_id)
    .bind(local_artifact_id.as_uuid())
    .bind(except)
    .fetch_one(executor.into_sqlx())
    .await
    .map_err(DbError::from)?)
}

/// Whether `snapshot_id` is still the latest ready suspend attempt of
/// `sandbox_id` under both the legacy timestamp-ordered selector and
/// capture-generation order, with a live storage location, and off-node restore
/// won't refuse the sandbox's history as unordered or outranked (or select a
/// different pinned or pre-claim capture). Requiring both selectors to agree —
/// and refusing ties on the latest timestamp, where the legacy selector has no
/// `id` tie-breaker — keeps unpinned local-cache eviction aligned with
/// timestamp-ordered restore readers before and during rollout while preventing
/// a late retry of an older capture from authorizing eviction over a newer
/// generation.
pub async fn is_latest_ready_suspend(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    snapshot_id: SnapshotId,
) -> Result<bool, CheckBackupError> {
    static IS_LATEST: LazyLock<String> = LazyLock::new(|| {
        let pinned = pplx_space_sandbox_portability::snapshot_is_current_local_artifact("sb", "s");
        let pin_pre_claim = pplx_space_sandbox_portability::restore_pin_predates_claim("sb");
        let window = pplx_space_sandbox_portability::registered_before_restore_claim("sb", "s");
        let retry_window =
            pplx_space_sandbox_portability::restore_retry_source_capture_window("sb", "s");
        let retry =
            pplx_space_sandbox_portability::restore_retry_source_capture_is_current("sb", "s");
        let unordered = pplx_space_sandbox_portability::restore_order_unordered("sb");
        let unordered_in_window =
            pplx_space_sandbox_portability::restore_order_unordered_in_retry_window("sb");
        let outranked =
            pplx_space_sandbox_portability::full_snapshot_outranked_by_generation("sb", "s");
        let rank_plain = pplx_space_sandbox_portability::capture_rank("s");
        let rank_window = pplx_space_sandbox_portability::capture_rank_in_retry_window("sb", "s");
        let captured = pplx_space_sandbox_portability::capture_registered_at("s");
        sql!(format!(
            "SELECT COALESCE((
                 SELECT s.id = $2 AND ssl.orphaned_at IS NULL
                 FROM snapshots s
                 JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = s.id
                 WHERE s.sandbox_id = $1
                   AND s.type = 'full'
                   AND (s.artifact_origin IS NULL OR s.artifact_origin = 'suspend')
                   AND s.state = 'ready'
                 ORDER BY s.timestamp DESC,
                          (s.id = $2) ASC,
                          ssl.orphaned_at IS NOT NULL ASC,
                          ssl.created_at DESC,
                          ssl.id DESC
                 LIMIT 1
             ), FALSE)
             AND COALESCE((
                 SELECT s.id = $2
                    AND ssl.orphaned_at IS NULL
                    AND CASE
                            WHEN sb.lifecycle = 'restoring' THEN
                                {pin_pre_claim} OR ({retry} AND NOT {unordered_in_window})
                            WHEN sb.current_local_artifact_id IS NOT NULL THEN TRUE
                            ELSE NOT {unordered} AND NOT {outranked}
                        END
                 FROM snapshots s
                 JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = s.id
                 JOIN sandboxes sb ON sb.id = s.sandbox_id
                 WHERE s.sandbox_id = $1
                   AND s.type = 'full'
                   AND (s.artifact_origin IS NULL OR s.artifact_origin = 'suspend')
                   AND s.state = 'ready'
                   AND CASE
                           WHEN sb.lifecycle = 'restoring' THEN
                               CASE
                                   WHEN {pin_pre_claim} THEN {pinned} AND {window}
                                   ELSE {retry_window}
                               END
                           WHEN sb.current_local_artifact_id IS NOT NULL THEN {pinned}
                           ELSE TRUE
                       END
                 ORDER BY CASE
                              WHEN sb.lifecycle = 'restoring' THEN {rank_window}
                              ELSE {rank_plain}
                          END DESC NULLS LAST,
                          {captured} DESC,
                          s.local_artifact_id DESC NULLS LAST,
                          s.timestamp DESC,
                          s.id DESC,
                          ssl.orphaned_at IS NOT NULL ASC,
                          ssl.created_at DESC,
                          ssl.id DESC
                 LIMIT 1
             ), FALSE)"
        ))
    });
    Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(IS_LATEST.as_str()))
        .bind(sandbox_id)
        .bind(snapshot_id)
        .fetch_one(executor.into_sqlx())
        .await
        .map_err(DbError::from)?)
}

/// Up to `limit` snapshot ids greater than `after` (all ids when `None`), in
/// ascending order, in whatever state each snapshot is.
///
/// One array avoids per-row wire/decoder overhead for a large id page.
pub async fn snapshot_ids_after(
    executor: impl Executor<'_>,
    after: Option<SnapshotId>,
    limit: i64,
) -> Result<Vec<SnapshotId>, DbError> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT ARRAY(
             SELECT id FROM snapshots
              WHERE id > COALESCE($1::UUID, '00000000-0000-0000-0000-000000000000'::UUID)
              ORDER BY id
              LIMIT $2
         )"
    ))
    .bind(after)
    .bind(limit)
    .fetch_one(executor.into_sqlx())
    .await?)
}

/// The live storage location recorded for a snapshot, as
/// [`org_storage_location`] reads it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OrgStorageLocation {
    /// The verbatim base-table value, which may be an encrypted-row stand-in.
    pub storage_connection_string: String,
    /// The snapshot is a fork copy still in `creating`: its destination is
    /// prepared and its bytes are not written yet.
    pub creating_fork_copy: bool,
}

/// The storage location recorded for `snapshot_id`, when it is not orphaned
/// and the snapshot belongs to `org_id` or to no organization. `None`
/// otherwise, including when the snapshot is another organization's.
pub async fn org_storage_location(
    executor: impl Executor<'_>,
    snapshot_id: SnapshotId,
    org_id: OrgId,
) -> Result<Option<OrgStorageLocation>, DbError> {
    let row: Option<(String, Option<bool>)> = sqlx::query_as(sql!(
        "SELECT location.storage_connection_string,
                snapshot.artifact_origin = 'fork' AND snapshot.state = 'creating'
         FROM snapshot_storage_locations location
         JOIN snapshots snapshot ON snapshot.id = location.snapshot_id
         WHERE location.snapshot_id = $1
           AND location.orphaned_at IS NULL
           AND COALESCE(snapshot.org_id, $2) = $2"
    ))
    .bind(snapshot_id)
    .bind(org_id.as_uuid())
    .fetch_optional(executor.into_sqlx())
    .await?;
    Ok(row.map(
        |(storage_connection_string, creating_fork_copy)| OrgStorageLocation {
            storage_connection_string,
            // NULL when the snapshot has no artifact origin: not a fork copy.
            creating_fork_copy: creating_fork_copy.unwrap_or(false),
        },
    ))
}

/// Fetch one snapshot catalog row by id.
///
/// Returns the same typed model for every read. `None` means no row has this id.
pub async fn get(
    executor: impl Executor<'_>,
    snapshot_id: SnapshotId,
) -> Result<Option<SnapshotRecord>, GetSnapshotError> {
    let row: Option<SnapshotRow> = sqlx::query_as(sql!(
        "SELECT sn.id, sn.sandbox_id, sn.type AS snapshot_kind, sn.state,
                sn.timestamp, sn.source_node_id, sn.label, sn.retention_tier,
                sn.vcpu, sn.memory_mib, sn.size_bytes, sn.template_id,
                sn.content_hash, sn.org_id, sn.failure_reason,
                sn.last_attempt_at, sn.local_artifact_id, sn.artifact_kind,
                sn.artifact_origin, sn.artifact_snapshot_name,
                sn.execution_metadata, sn.generation, sn.written_off_node,
                ssl.id AS storage_location_id,
                ssl.snapshot_id AS storage_location_snapshot_id,
                ssl.storage_connection_string,
                ssl.created_at AS storage_location_created_at,
                ssl.org_id AS storage_location_org_id,
                ssl.orphaned_at AS storage_location_orphaned_at
         FROM snapshots sn
         LEFT JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = sn.id
         WHERE sn.id = $1"
    ))
    .bind(snapshot_id.as_uuid())
    .fetch_optional(executor.into_sqlx())
    .await
    .map_err(DbError::from)?;

    row.map(SnapshotRecord::try_from).transpose()
}

impl TryFrom<SnapshotRow> for SnapshotRecord {
    type Error = GetSnapshotError;

    fn try_from(row: SnapshotRow) -> Result<Self, Self::Error> {
        let snapshot_id = row.id;
        let kind = SnapshotKind::from_str(&row.snapshot_kind).map_err(|source| {
            GetSnapshotError::InvalidKind {
                snapshot_id,
                source,
            }
        })?;
        let state = SnapshotState::from_str(&row.state).map_err(|source| {
            GetSnapshotError::InvalidState {
                snapshot_id,
                source,
            }
        })?;
        let storage_location = snapshot_storage_location(snapshot_id, &row)?;
        let timestamp = snapshot_timestamp(snapshot_id, "timestamp", row.timestamp)?;
        let template_id = row
            .template_id
            .map(|value| {
                TemplateName::try_from(value).map_err(|source| {
                    GetSnapshotError::InvalidTemplateName {
                        snapshot_id,
                        source,
                    }
                })
            })
            .transpose()?;
        let content_hash = row.content_hash.map(SnapshotContentHash::from_stored);
        let last_attempt_at = row
            .last_attempt_at
            .map(|value| snapshot_timestamp(snapshot_id, "last_attempt_at", value))
            .transpose()?;
        let artifact = snapshot_artifact(
            snapshot_id,
            row.local_artifact_id,
            row.artifact_kind,
            row.artifact_origin,
            row.artifact_snapshot_name,
        )?;
        let execution_metadata = row
            .execution_metadata
            .map(|value| {
                serde_json::from_value(value.0).map_err(|source| {
                    GetSnapshotError::InvalidExecutionMetadata {
                        snapshot_id,
                        source,
                    }
                })
            })
            .transpose()?;
        let generation = row
            .generation
            .map(|value| {
                ExecutionGeneration::new(value).map_err(|source| {
                    GetSnapshotError::InvalidGeneration {
                        snapshot_id,
                        source,
                    }
                })
            })
            .transpose()?;
        Ok(Self {
            id: snapshot_id,
            sandbox_id: row.sandbox_id,
            kind,
            state,
            timestamp,
            source_node_id: row.source_node_id,
            label: row.label,
            retention_tier: row.retention_tier,
            vcpu: row.vcpu,
            memory_mib: row.memory_mib,
            size_bytes: row.size_bytes,
            template_id,
            content_hash,
            org_id: row.org_id,
            failure_reason: row.failure_reason,
            last_attempt_at,
            artifact,
            execution_metadata,
            generation,
            written_off_node: row.written_off_node,
            storage_location,
        })
    }
}

fn snapshot_timestamp(
    snapshot_id: SnapshotId,
    column: &'static str,
    value: OffsetDateTime,
) -> Result<Timestamp, GetSnapshotError> {
    Timestamp::from_nanosecond(value.unix_timestamp_nanos()).map_err(|source| {
        GetSnapshotError::InvalidTimestamp {
            snapshot_id,
            column,
            source,
        }
    })
}

fn snapshot_storage_location(
    snapshot_id: SnapshotId,
    row: &SnapshotRow,
) -> Result<Option<SnapshotStorageLocationRecord>, GetSnapshotError> {
    let location = match (
        row.storage_location_id,
        row.storage_location_snapshot_id,
        row.storage_connection_string.as_deref(),
        row.storage_location_created_at,
    ) {
        (None, None, None, None) => return Ok(None),
        (Some(id), Some(location_snapshot_id), Some(connection_string), Some(created_at)) => {
            SnapshotStorageLocationRecord {
                id,
                snapshot_id: location_snapshot_id,
                storage_connection_string: connection_string.to_owned(),
                created_at: snapshot_timestamp(
                    snapshot_id,
                    "storage_location.created_at",
                    created_at,
                )?,
                org_id: row.storage_location_org_id,
                orphaned_at: row
                    .storage_location_orphaned_at
                    .map(|value| {
                        snapshot_timestamp(snapshot_id, "storage_location.orphaned_at", value)
                    })
                    .transpose()?,
            }
        }
        _ => return Err(GetSnapshotError::InvalidStorageLocation { snapshot_id }),
    };
    if location.snapshot_id != snapshot_id {
        return Err(GetSnapshotError::InvalidStorageLocation { snapshot_id });
    }
    Ok(Some(location))
}

fn snapshot_artifact(
    snapshot_id: SnapshotId,
    local_artifact_id: Option<LocalArtifactId>,
    artifact_kind: Option<String>,
    artifact_origin: Option<String>,
    snapshot_name: Option<String>,
) -> Result<Option<SnapshotArtifact>, GetSnapshotError> {
    let (artifact_kind, artifact_origin) = match (artifact_kind, artifact_origin) {
        (None, None) if local_artifact_id.is_none() && snapshot_name.is_none() => return Ok(None),
        (Some(kind), Some(origin)) => (kind, origin),
        _ => return Err(GetSnapshotError::InvalidArtifactIdentity { snapshot_id }),
    };
    let kind = ArtifactKind::from_str(&artifact_kind).map_err(|source| {
        GetSnapshotError::InvalidArtifactKind {
            snapshot_id,
            source,
        }
    })?;
    let origin = ArtifactOrigin::from_str(&artifact_origin).map_err(|source| {
        GetSnapshotError::InvalidArtifactOrigin {
            snapshot_id,
            source,
        }
    })?;
    let snapshot_name = snapshot_name
        .map(|value| {
            SnapshotName::try_from(value).map_err(|source| {
                GetSnapshotError::InvalidArtifactSnapshotName {
                    snapshot_id,
                    source,
                }
            })
        })
        .transpose()?;

    SnapshotArtifact::new(local_artifact_id, kind, origin, snapshot_name)
        .map(Some)
        .map_err(|_| GetSnapshotError::InvalidArtifactIdentity { snapshot_id })
}

/// Whether [`insert`] wrote the snapshot row or found the same identity already
/// registered.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum InsertOutcome {
    /// This call's transaction wrote the row.
    Created,
    /// A committed row with the same identity already existed.
    AlreadyRegistered,
}

/// Hash seed for serializing concurrent registrations of the same
/// `(sandbox_id, local_artifact_id)` so capture generation inheritance and
/// monotonic attempt timestamps cannot race.
const CAPTURE_GENERATION_LOCK_SEED: i64 = 581_204_337;

/// Insert one snapshot and its single durable storage location.
///
/// The operation is idempotent for the same durable identity and exact URI,
/// and reports which case it took so a caller can admit a new registration
/// under conditions a replay doesn't have to meet again. Reusing the snapshot
/// id for different content or a different location is a domain conflict. A
/// new registration for an artifact that already recorded a capture generation
/// inherits that generation. The caller owns the transaction so the two-table
/// mutation cannot be committed partially.
///
/// The caller must pass its open `READ COMMITTED` transaction; other isolation
/// levels are rejected so lock-then-read route guards see committed stages/orphans.
pub async fn insert<C>(
    tx: &mut C,
    snapshot: &NewSnapshot,
) -> Result<(SnapshotRecord, InsertOutcome), InsertSnapshotError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let artifact = snapshot.artifact.as_ref();
    let local_artifact_id = artifact.and_then(SnapshotArtifact::local_artifact_id);
    let execution = snapshot
        .execution_metadata
        .as_ref()
        .map(SnapshotExecutionMetadata::execution);
    let state_format = execution.and_then(|metadata| metadata.state_format());
    let content_hash = snapshot
        .content_hash
        .as_ref()
        .map(SnapshotContentHash::as_stored);

    // Enforce READ COMMITTED and serialize per-artifact capture generation and
    // per-snapshot staging/registration before writing rows.
    let snapshot_id = snapshot.id;
    orphan_locations::require_read_committed(&mut *tx).await?;
    if let Some(artifact_id) = local_artifact_id {
        sqlx::query(sql!(
            "SELECT pg_advisory_xact_lock(hashtextextended($1::text, $2))"
        ))
        .bind(artifact_id.as_uuid())
        .bind(CAPTURE_GENERATION_LOCK_SEED)
        .execute((&mut *tx).into_sqlx())
        .await
        .map_err(DbError::from)?;
    }
    orphan_locations::lock_snapshot_stage(&mut *tx, snapshot_id).await?;

    // Keep the conflict target implicit: snapshots has both a primary key on
    // id and a unique constraint on (id, org_id), and concurrent idempotent
    // inserts may collide on either one.
    //
    // Probe `existing` (`snapshots`) before `parent` (`sandboxes FOR KEY SHARE`)
    // so an idempotent replay never reverses `finalize_backup_attempt`'s
    // `snapshots -> sandboxes` lock order (`40P01`). For new rows without an
    // explicit caller timestamp, `FOR KEY SHARE` serializes behind an in-flight
    // restore claim (`FOR UPDATE` on `sandboxes`), and `GREATEST(NOW(), ...)`
    // stamps exact `NOW()` on first registrations while flooring retries and
    // in-flight restores at `restoring.lifecycle_changed_at` and
    // `prior_artifact.timestamp_floor`.
    let inserted_id: Option<Uuid> = sqlx::query_scalar(sql!(
        "INSERT INTO snapshots
             (id, sandbox_id, type, state, source_node_id, vcpu, memory_mib,
              size_bytes, template_id, content_hash, org_id,
              local_artifact_id, artifact_kind, artifact_origin,
              artifact_snapshot_name, runtime, runtime_version, guest_os,
              guest_arch, state_format_name, state_format_version,
              execution_metadata, generation, written_off_node, \"timestamp\")
         SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11,
                $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22,
                COALESCE(
                    (SELECT recorded.generation
                       FROM snapshots recorded
                      WHERE $12::UUID IS NOT NULL
                        AND recorded.sandbox_id = $2
                        AND recorded.local_artifact_id = $12
                        AND recorded.artifact_kind = $13
                        AND recorded.generation IS NOT NULL
                      ORDER BY recorded.timestamp, recorded.id
                      LIMIT 1),
                    $23),
                $24,
                COALESCE(
                    $25,
                    CASE
                        WHEN LOWER(TRIM(parent.lifecycle)) = 'restoring' THEN
                            GREATEST(
                                NOW(),
                                COALESCE(parent.lifecycle_changed_at, NOW()),
                                COALESCE(prior_artifact.timestamp_floor, '-infinity'::timestamptz)
                            )
                        ELSE GREATEST(
                            NOW(),
                            COALESCE(prior_artifact.timestamp_floor, '-infinity'::timestamptz)
                        )
                    END)
           FROM (SELECT 1) AS one
           LEFT JOIN (
               SELECT id
                 FROM snapshots
                WHERE id = $1
                  FOR KEY SHARE
           ) AS existing ON TRUE
           LEFT JOIN LATERAL (
               SELECT lifecycle, lifecycle_changed_at
                 FROM sandboxes
                WHERE id = $2
                  AND existing.id IS NULL
                  AND $25::TIMESTAMPTZ IS NULL
                  FOR KEY SHARE
           ) AS parent ON existing.id IS NULL AND $25::TIMESTAMPTZ IS NULL
           LEFT JOIN LATERAL (
               SELECT MAX(prior.\"timestamp\") + INTERVAL '1 microsecond' AS timestamp_floor
                 FROM snapshots prior
                WHERE $12::UUID IS NOT NULL
                  AND prior.sandbox_id = $2
                  AND prior.type = $3
                  AND prior.local_artifact_id = $12
                  AND prior.artifact_kind IS NOT DISTINCT FROM $13
                  AND existing.id IS NULL
                  AND $25::TIMESTAMPTZ IS NULL
           ) AS prior_artifact ON existing.id IS NULL AND $25::TIMESTAMPTZ IS NULL AND $12::UUID IS NOT NULL
          WHERE existing.id IS NULL
         ON CONFLICT DO NOTHING
         RETURNING id"
    ))
    .bind(snapshot.id.as_uuid())
    .bind(snapshot.sandbox_id.as_uuid())
    .bind(snapshot.kind.as_str())
    .bind(snapshot.state.as_str())
    .bind(snapshot.source_node_id.map(NodeId::as_uuid))
    .bind(snapshot.vcpu)
    .bind(snapshot.memory_mib)
    .bind(snapshot.size_bytes)
    .bind(snapshot.template_id.as_ref().map(TemplateName::as_str))
    .bind(content_hash)
    .bind(snapshot.org_id)
    .bind(local_artifact_id.map(LocalArtifactId::as_uuid))
    .bind(artifact.map(|artifact| artifact.kind().as_str()))
    .bind(artifact.map(|artifact| artifact.origin().as_str()))
    .bind(
        artifact
            .and_then(SnapshotArtifact::snapshot_name)
            .map(SnapshotName::as_str),
    )
    .bind(execution.map(|metadata| metadata.runtime().kind.alias()))
    .bind(execution.map(|metadata| metadata.runtime().version.as_str()))
    .bind(execution.map(|metadata| metadata.guest().os.as_str()))
    .bind(execution.map(|metadata| metadata.guest().architecture.as_str()))
    .bind(state_format.map(|identity| identity.format.as_str()))
    .bind(state_format.map(|identity| identity.version.as_str()))
    .bind(snapshot.execution_metadata.as_ref().map(Json))
    .bind(snapshot.generation.map(ExecutionGeneration::get))
    .bind(snapshot.written_off_node)
    .bind(
        snapshot
            .timestamp
            .map(|timestamp| {
                OffsetDateTime::from_unix_timestamp_nanos(timestamp.as_nanosecond()).map_err(|_| {
                    InsertSnapshotError::UnrepresentableTimestamp {
                        snapshot_id: snapshot.id,
                    }
                })
            })
            .transpose()?,
    )
    .fetch_optional((&mut *tx).into_sqlx())
    .await
    .map_err(DbError::from)?;

    if inserted_id.is_none() {
        let persisted = load_after_insert(tx, snapshot.id).await?;
        if !same_snapshot_identity(&persisted, snapshot) {
            return Err(InsertSnapshotError::IdentityConflict {
                snapshot_id: snapshot.id,
            });
        }
        if let Some(location) = persisted.storage_location() {
            if location.storage_connection_string() != snapshot.storage_uri.as_wire() {
                return Err(InsertSnapshotError::StorageLocationConflict {
                    snapshot_id: snapshot.id,
                });
            }
            if let Some(stage) = snapshot.staged_location
                && (location.id() != snapshot.id.as_uuid()
                    || location.created_at().as_nanosecond() != stage.0.unix_timestamp_nanos())
            {
                return Err(InsertSnapshotError::LocationOrphaned {
                    snapshot_id: snapshot.id,
                });
            }
            return Ok((persisted, InsertOutcome::AlreadyRegistered));
        }
    }

    // Serialize on the snapshot stage and destination route before attaching a location.
    orphan_locations::lock_snapshot_stage(&mut *tx, snapshot_id).await?;
    orphan_locations::lock_storage_route(&mut *tx, &snapshot.storage_uri).await?;
    if orphan_locations::orphan_pending(&mut *tx, &snapshot.storage_uri).await? {
        if inserted_id.is_some() {
            delete_unattached_snapshot(&mut *tx, snapshot_id).await?;
        }
        return Err(InsertSnapshotError::LocationOrphaned { snapshot_id });
    }

    let adopted = if let Some(stage) = snapshot.staged_location {
        let (prefix, region, endpoint, path_style) =
            orphan_locations::route_parts(&snapshot.storage_uri);
        sqlx::query(sqlx::AssertSqlSafe(ADOPT_STAGED_LOCATION_SQL.as_str()))
            .bind(snapshot_id.as_uuid())
            .bind(snapshot.storage_uri.as_wire())
            .bind(snapshot.org_id)
            .bind(stage.0)
            .bind(prefix)
            .bind(region)
            .bind(endpoint)
            .bind(path_style)
            .execute((&mut *tx).into_sqlx())
            .await
            .map_err(DbError::from)?
            .rows_affected()
    } else {
        0
    };

    if adopted == 0 {
        let q_unowned = sql!(
            "SELECT orphaned_at IS NOT NULL, created_at FROM snapshot_storage_locations WHERE id = $1 AND snapshot_id IS NULL"
        );
        let unowned: Option<(bool, OffsetDateTime)> = sqlx::query_as(q_unowned)
            .bind(snapshot_id.as_uuid())
            .fetch_optional((&mut *tx).into_sqlx())
            .await
            .map_err(DbError::from)?;
        let refusal = match (unowned, snapshot.staged_location) {
            (Some((true, _)), _) | (None, Some(_)) => {
                Some(InsertSnapshotError::LocationOrphaned { snapshot_id })
            }
            (Some((false, at)), Some(stage)) if at != stage.0 => {
                Some(InsertSnapshotError::LocationOrphaned { snapshot_id })
            }
            (Some((false, _)), _) => {
                Some(InsertSnapshotError::StorageLocationConflict { snapshot_id })
            }
            (None, None)
                if orphan_locations::active_stage_conflicts(
                    &mut *tx,
                    snapshot_id,
                    &snapshot.storage_uri,
                )
                .await? =>
            {
                Some(InsertSnapshotError::StorageLocationConflict { snapshot_id })
            }
            (None, None) => None,
        };
        if let Some(err) = refusal {
            if inserted_id.is_some() {
                delete_unattached_snapshot(&mut *tx, snapshot_id).await?;
            }
            return Err(err);
        }
        sqlx::query(sql!(
            "INSERT INTO snapshot_storage_locations
                 (snapshot_id, storage_connection_string, org_id)
             VALUES ($1, $2, $3)
             ON CONFLICT (snapshot_id) DO NOTHING"
        ))
        .bind(snapshot_id.as_uuid())
        .bind(snapshot.storage_uri.as_wire())
        .bind(snapshot.org_id)
        .execute((&mut *tx).into_sqlx())
        .await
        .map_err(DbError::from)?;
    }

    let persisted = load_after_insert(tx, snapshot.id).await?;
    let Some(location) = persisted.storage_location() else {
        return Err(InsertSnapshotError::MissingStorageLocation {
            snapshot_id: snapshot.id,
        });
    };
    if location.storage_connection_string() != snapshot.storage_uri.as_wire() {
        return Err(InsertSnapshotError::StorageLocationConflict {
            snapshot_id: snapshot.id,
        });
    }
    let outcome = if inserted_id.is_some() {
        InsertOutcome::Created
    } else {
        InsertOutcome::AlreadyRegistered
    };
    Ok((persisted, outcome))
}

static ADOPT_STAGED_LOCATION_SQL: LazyLock<String> = LazyLock::new(|| {
    let same_stage = orphan_locations::same_route_sql("storage_connection_string", "$2", 5);
    sql!(format!(
        "UPDATE snapshot_storage_locations
            SET snapshot_id = $1, storage_connection_string = $2, org_id = $3
          WHERE id = $1 AND created_at = $4 AND snapshot_id IS NULL AND orphaned_at IS NULL AND {same_stage}
            AND NOT EXISTS (SELECT 1 FROM snapshot_storage_locations a WHERE a.snapshot_id = $1)"
    ))
});

async fn delete_unattached_snapshot(
    tx: &mut impl orphan_locations::TxHandle,
    snapshot_id: SnapshotId,
) -> Result<(), DbError> {
    sqlx::query(sql!("DELETE FROM snapshots WHERE id = $1"))
        .bind(snapshot_id.as_uuid())
        .execute(tx.cx())
        .await?;
    Ok(())
}

async fn load_after_insert<C>(
    tx: &mut C,
    snapshot_id: SnapshotId,
) -> Result<SnapshotRecord, InsertSnapshotError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    get(&mut *tx, snapshot_id)
        .await
        .map_err(|source| InsertSnapshotError::Load {
            snapshot_id,
            source,
        })?
        .ok_or(InsertSnapshotError::Missing { snapshot_id })
}

fn same_snapshot_identity(persisted: &SnapshotRecord, expected: &NewSnapshot) -> bool {
    persisted.sandbox_id() == expected.sandbox_id
        && persisted.kind() == expected.kind
        && persisted.org_id() == Some(expected.org_id)
        && persisted.artifact() == expected.artifact.as_ref()
        && persisted.is_written_off_node() == expected.written_off_node
        && match (
            persisted.execution_metadata(),
            expected.execution_metadata.as_ref(),
        ) {
            (Some(persisted), Some(expected)) => persisted.same_artifact_identity(expected),
            (None, None) => true,
            _ => false,
        }
}

#[cfg(test)]
mod tests;
