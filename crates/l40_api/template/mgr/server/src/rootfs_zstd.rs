//! Template rootfs paths, and the zstd file codec called with template-mgr's
//! compression level, read mode and backing policy.

use std::path::{Path, PathBuf};

use pplx_space_artifact_model::{
    TEMPLATE_ROOTFS_FILE, TEMPLATE_ROOTFS_ZSTD_FILE, TEMPLATE_ROOTFS_ZSTD_LEVEL,
};
pub(crate) use pplx_space_zstd_file_codec::{
    RootfsZstdDecompressStats, RootfsZstdError, RootfsZstdStats, hash_rootfs_file,
};

pub(crate) fn rootfs_path(build_dir: &Path) -> PathBuf {
    build_dir.join(TEMPLATE_ROOTFS_FILE)
}

pub(crate) fn compressed_rootfs_path(build_dir: &Path) -> PathBuf {
    build_dir.join(TEMPLATE_ROOTFS_ZSTD_FILE)
}

pub(crate) fn compress_rootfs(
    rootfs_path: &Path,
    compressed_path: &Path,
    read_mode: crate::file_reader::TemplateReadMode,
) -> Result<RootfsZstdStats, RootfsZstdError> {
    pplx_space_zstd_file_codec::compress_rootfs(
        rootfs_path,
        compressed_path,
        TEMPLATE_ROOTFS_ZSTD_LEVEL,
        |file| read_mode.reader(file),
    )
}

pub(crate) fn decompress_rootfs(
    compressed_path: &Path,
    rootfs_path: &Path,
    expected_rootfs_hash: Option<&str>,
    backing_policy: crate::rootfs_backing::RootfsBackingPolicy,
) -> Result<RootfsZstdDecompressStats, RootfsZstdError> {
    pplx_space_zstd_file_codec::decompress_rootfs(
        compressed_path,
        rootfs_path,
        expected_rootfs_hash,
        |file| backing_policy.prepare_empty(file),
    )
}

#[cfg(test)]
mod tests;
