//! What the plain volume files on this node may still write.
//!
//! Such a file is sparse: it has the volume's full size as its length from the
//! start, and `statvfs` sees only the blocks already written.

use std::fs;
use std::io::ErrorKind;
use std::os::unix::fs::MetadataExt as _;
use std::path::Path;

use pplx_space_drive_backend::file::DISK_FILE_NAME;
use pplx_space_public_api::limits::MAX_VOLUME_MIB;

/// Counted for a volume whose file cannot be read: the largest size a volume
/// can be created with, so that an unknown is never counted as nothing.
const UNREADABLE_VOLUME_BYTES: u64 = MAX_VOLUME_MIB * 1024 * 1024;

/// What the volume files on the node may still write.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct VolumeFiles {
    /// Length minus allocated bytes, summed over `root/<volume>/disk.img`.
    pub(crate) unwritten_bytes: u64,
    /// Entries that could not be read and count the largest size.
    pub(crate) unreadable_entries: u64,
}

impl VolumeFiles {
    /// Nothing is known yet: counted as one volume that cannot be read.
    pub(crate) const UNKNOWN: Self = Self {
        unwritten_bytes: UNREADABLE_VOLUME_BYTES,
        unreadable_entries: 1,
    };
}

/// Lists the volume files.
///
/// A missing `root` or file is zero. A volume whose file cannot be read, or is
/// not a regular file, counts [`UNREADABLE_VOLUME_BYTES`]. When `root` itself
/// cannot be listed the volumes are unknown: the answer is then `previous`,
/// and at least one unreadable volume.
pub(crate) fn list_volume_files(root: &Path, previous: VolumeFiles) -> VolumeFiles {
    let unlisted = |listed: VolumeFiles| VolumeFiles {
        unwritten_bytes: previous
            .unwritten_bytes
            .max(listed.unwritten_bytes)
            .max(UNREADABLE_VOLUME_BYTES),
        unreadable_entries: previous
            .unreadable_entries
            .max(listed.unreadable_entries.saturating_add(1)),
    };
    let entries = match fs::read_dir(root) {
        Ok(entries) => entries,
        Err(error) if error.kind() == ErrorKind::NotFound => return VolumeFiles::default(),
        Err(error) => {
            tracing::warn!(%error, "cannot list the volume files");
            return unlisted(VolumeFiles::default());
        }
    };
    let mut listed = VolumeFiles::default();
    for entry in entries {
        let entry = match entry {
            Ok(entry) => entry,
            Err(error) => {
                tracing::warn!(%error, "cannot list every volume file");
                return unlisted(listed);
            }
        };
        let unwritten = match fs::symlink_metadata(entry.path().join(DISK_FILE_NAME)) {
            Ok(file) if file.is_file() => {
                Some(file.len().saturating_sub(file.blocks().saturating_mul(512)))
            }
            Ok(_) => None,
            // No file yet, or an entry of the root that is no directory.
            Err(error)
                if matches!(error.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) =>
            {
                Some(0)
            }
            Err(error) => {
                tracing::warn!(%error, "cannot read a volume file");
                None
            }
        };
        if unwritten.is_none() {
            listed.unreadable_entries = listed.unreadable_entries.saturating_add(1);
        }
        listed.unwritten_bytes = listed
            .unwritten_bytes
            .saturating_add(unwritten.unwrap_or(UNREADABLE_VOLUME_BYTES));
    }
    listed
}
