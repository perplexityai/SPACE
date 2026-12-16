//! Cluster-controller entry point for the S3-backed [`MemoryDrop`].
//!
//! Constructs the cluster controller's [`MemoryDrop`] via
//! [`MemoryDrop::from_env`] for off-node `drop_sandbox_memory` operations.

use pplx_space_control_plane::controllers::sandbox::memory_drop::MemoryDrop;

/// The memory drop, when `SPACE_MEMORY_DROP_ENABLED` is set.
pub(crate) fn from_env() -> Option<MemoryDrop> {
    MemoryDrop::from_env()
}
