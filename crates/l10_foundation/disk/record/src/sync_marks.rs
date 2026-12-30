//! The marks around the sync of a layer file that an attach brought. A mark
//! is an empty file in the volume's folder: `syncing-<layer id>` while the
//! sync runs, and `sync-failed-<layer id>` once it heard an error. A later
//! sync can answer well although the data is lost, so both stay for good,
//! and a sync that never ended leaves the first.

use std::ffi::OsStr;
use std::fs::{metadata, symlink_metadata};
use std::io;
use std::path::{Path, PathBuf};

use uuid::Uuid;

use crate::Layer;

const SYNCING: &str = "syncing-";
const SYNC_FAILED: &str = "sync-failed-";

/// What a mark says of the data of a layer file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncLoss {
    /// A sync heard an error.
    Lost,
    /// A sync did not end, so what it did is not known.
    MayBeMissing,
}

#[must_use]
pub fn syncing_mark(volume_dir: &Path, layer: Uuid) -> PathBuf {
    volume_dir.join(format!("{SYNCING}{layer}"))
}

#[must_use]
pub fn sync_failed_mark(volume_dir: &Path, layer: Uuid) -> PathBuf {
    volume_dir.join(format!("{SYNC_FAILED}{layer}"))
}

#[must_use]
pub fn is_sync_mark(name: &OsStr) -> bool {
    let name = name.as_encoded_bytes();
    [SYNCING, SYNC_FAILED]
        .iter()
        .any(|prefix| name.starts_with(prefix.as_bytes()))
}

const UNPROVEN: &str = ".unproven";

/// The name under which a layer file that is replaced stays until the volume
/// rests or is forgotten.
#[must_use]
pub fn unproven_name(file: &str) -> String {
    format!("{file}{UNPROVEN}")
}

#[must_use]
pub fn is_unproven(name: &OsStr) -> bool {
    name.as_encoded_bytes().ends_with(UNPROVEN.as_bytes())
}

/// Any entry with the name is the mark. No link is followed.
fn there(path: &Path) -> io::Result<bool> {
    match symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

/// Whether `layer` has a mark under either name.
///
/// # Errors
/// When the folder cannot be looked at, which is never read as no mark.
pub fn sync_marked(volume_dir: &Path, layer: Uuid) -> io::Result<bool> {
    // In a folder that is not there, no mark is found either.
    metadata(volume_dir)?;
    Ok(there(&sync_failed_mark(volume_dir, layer))? || there(&syncing_mark(volume_dir, layer))?)
}

/// The worst that the marks say of `layers`. Ask only while no sync of the
/// volume runs: a running one reads as [`SyncLoss::MayBeMissing`].
///
/// # Errors
/// As for [`sync_marked`].
pub fn sync_loss(volume_dir: &Path, layers: &[Layer]) -> io::Result<Option<SyncLoss>> {
    metadata(volume_dir)?;
    let mut loss = None;
    for layer in layers {
        if there(&sync_failed_mark(volume_dir, layer.id))? {
            return Ok(Some(SyncLoss::Lost));
        }
        if there(&syncing_mark(volume_dir, layer.id))? {
            loss = Some(SyncLoss::MayBeMissing);
        }
    }
    Ok(loss)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn layer(id: u128) -> Layer {
        Layer {
            id: Uuid::from_u128(id),
            size: 1,
            key: None,
            local: None,
            stored: false,
            object: None,
        }
    }

    #[test]
    fn a_failed_mark_is_said_over_an_unended_one() {
        let folder = tempfile::tempdir().unwrap();
        let layers = [layer(1), layer(2)];
        let [first, second] = [layers[0].id, layers[1].id];
        let loss = || sync_loss(folder.path(), &layers).unwrap();
        assert_eq!(loss(), None);
        std::fs::File::create(syncing_mark(folder.path(), first)).unwrap();
        assert_eq!(loss(), Some(SyncLoss::MayBeMissing));
        std::fs::File::create(sync_failed_mark(folder.path(), second)).unwrap();
        assert_eq!(loss(), Some(SyncLoss::Lost));
    }

    // A folder that cannot be looked at must not read as no mark.
    #[test]
    fn marks_that_cannot_be_looked_at_are_an_error() {
        let folder = tempfile::tempdir().unwrap();
        let file = folder.path().join("no-folder");
        std::fs::File::create(&file).unwrap();
        sync_loss(&file, &[layer(1)]).unwrap_err();
    }

    #[test]
    fn a_missing_volume_folder_is_not_read_as_no_mark() {
        let folder = tempfile::tempdir().unwrap();
        let missing = folder.path().join("gone");
        sync_marked(&missing, Uuid::from_u128(1)).unwrap_err();
        sync_loss(&missing, &[layer(1)]).unwrap_err();
        sync_loss(&missing, &[]).unwrap_err();
    }
}
