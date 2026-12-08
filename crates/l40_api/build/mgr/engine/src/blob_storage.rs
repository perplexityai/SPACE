use std::path::PathBuf;

use pplx_space_node_disk_admission::DEFAULT_MIN_AVAILABLE_BYTES;

pub use pplx_space_disk_headroom::BlobStorageError;
pub(crate) use pplx_space_disk_headroom::{BlobStorageAdmission, BlobStorageReservation};

use crate::storage::env_u64;

const ENV_MIN_AVAILABLE_BYTES: &str = "SPACE_BUILDER_BLOB_MIN_AVAILABLE_BYTES";

pub(crate) fn from_env(root: PathBuf) -> BlobStorageAdmission {
    BlobStorageAdmission::new(
        root,
        env_u64(ENV_MIN_AVAILABLE_BYTES, DEFAULT_MIN_AVAILABLE_BYTES),
    )
}
