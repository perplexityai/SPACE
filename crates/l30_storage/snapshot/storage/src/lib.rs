#![doc = include_str!("../README.md")]

use pplx_space_artifact_model::StorageUri;

#[cfg(feature = "s3")]
pub mod s3;

/// Outcome of deleting one snapshot prefix.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeletePrefixOutcome {
    Deleted { count: u64 },
    AlreadyGone,
}

#[derive(Debug, thiserror::Error)]
pub enum DeletePrefixError {
    #[error("object store delete failed: {0}")]
    Backend(String),
    /// The prefix is not the directory of one suspend-snapshot attempt, or
    /// a directory below one, so the objects under it are not the bytes of
    /// one snapshot. Nothing was listed and nothing was deleted. The same
    /// prefix is refused each time.
    #[error("refusing to delete outside the snapshot tree: key prefix {key_prefix:?}")]
    OutsideSnapshotTree { key_prefix: String },
}

/// Backend-neutral operation for deleting the bytes below a parsed snapshot
/// prefix. Partial backend deletion must return an error. A prefix that
/// [`pplx_space_artifact_model::is_inside_snapshot_tree`] refuses must return
/// [`DeletePrefixError::OutsideSnapshotTree`] before any object is read.
pub trait StorageBackend: Send + Sync + 'static {
    fn delete_prefix(
        &self,
        uri: &StorageUri,
    ) -> impl std::future::Future<Output = Result<DeletePrefixOutcome, DeletePrefixError>> + Send;
}
