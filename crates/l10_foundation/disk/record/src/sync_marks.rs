//! The marks around the sync of a layer file that an attach brought. A mark
//! is an empty file in the volume's folder: `syncing-<layer id>` while the
//! sync runs, and `sync-failed-<layer id>` once it heard an error. A later
//! sync can answer well although the data is lost, so both stay for good,
//! and a sync that never ended leaves the first.

use std::ffi::OsStr;
use std::fs::{File, OpenOptions, metadata};
use std::io;
use std::os::unix::fs::{MetadataExt as _, OpenOptionsExt as _};
use std::path::{Path, PathBuf};

use nix::errno::Errno;
use nix::fcntl::AtFlags;
use nix::sys::stat::fstatat;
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

/// Any entry with the name of `mark` is the mark. No link is followed.
fn there(folder: &File, mark: &Path) -> io::Result<bool> {
    let name = mark.file_name().ok_or(io::ErrorKind::InvalidInput)?;
    match fstatat(folder, name, AtFlags::AT_SYMLINK_NOFOLLOW) {
        Ok(_) => Ok(true),
        Err(Errno::ENOENT) => Ok(false),
        Err(error) => Err(error.into()),
    }
}

/// Runs `look` with the folder at `path` held open. A folder that was removed
/// or moved meanwhile is an error: what was not found in it says nothing.
fn in_folder<T>(path: &Path, look: impl FnOnce(&File) -> io::Result<T>) -> io::Result<T> {
    let folder = OpenOptions::new()
        .read(true)
        .custom_flags(nix::libc::O_DIRECTORY)
        .open(path)?;
    let found = look(&folder)?;
    let (held, named) = (folder.metadata()?, metadata(path)?);
    if (held.dev(), held.ino()) != (named.dev(), named.ino()) {
        return Err(io::Error::other("the folder of the marks was replaced"));
    }
    Ok(found)
}

/// Whether `layer` has a mark under either name.
///
/// # Errors
/// When the folder cannot be looked at, which is never read as no mark.
pub fn sync_marked(volume_dir: &Path, layer: Uuid) -> io::Result<bool> {
    in_folder(volume_dir, |folder| {
        Ok(there(folder, &sync_failed_mark(volume_dir, layer))?
            || there(folder, &syncing_mark(volume_dir, layer))?)
    })
}

/// The worst that the marks say of `layers`. Ask only while no sync of the
/// volume runs: a running one reads as [`SyncLoss::MayBeMissing`].
///
/// # Errors
/// As for [`sync_marked`].
pub fn sync_loss(volume_dir: &Path, layers: &[Layer]) -> io::Result<Option<SyncLoss>> {
    in_folder(volume_dir, |folder| {
        let mut loss = None;
        for layer in layers {
            if there(folder, &sync_failed_mark(volume_dir, layer.id))? {
                return Ok(Some(SyncLoss::Lost));
            }
            if there(folder, &syncing_mark(volume_dir, layer.id))? {
                loss = Some(SyncLoss::MayBeMissing);
            }
        }
        Ok(loss)
    })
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
        sync_loss(&file, &[]).unwrap_err();
    }

    #[test]
    fn a_missing_volume_folder_is_not_read_as_no_mark() {
        let folder = tempfile::tempdir().unwrap();
        let missing = folder.path().join("gone");
        sync_marked(&missing, Uuid::from_u128(1)).unwrap_err();
        sync_loss(&missing, &[layer(1)]).unwrap_err();
        sync_loss(&missing, &[]).unwrap_err();
    }

    #[test]
    fn a_folder_that_leaves_its_path_during_the_lookups_is_an_error() {
        let temp = tempfile::tempdir().unwrap();
        let (path, moved) = (temp.path().join("volume"), temp.path().join("moved"));
        std::fs::create_dir(&path).unwrap();
        in_folder(&path, |_| std::fs::remove_dir(&path)).unwrap_err();
        std::fs::create_dir(&path).unwrap();
        in_folder(&path, |_| {
            std::fs::rename(&path, &moved)?;
            std::fs::create_dir(&path)
        })
        .unwrap_err();
    }
}
