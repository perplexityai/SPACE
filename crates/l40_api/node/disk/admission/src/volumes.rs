//! What the volumes on this node may still write.
//!
//! A plain volume file is sparse: it has the volume's full size as its length
//! from the start. A layered volume has a data and an index file that grow as
//! it is written. In both cases `statvfs` sees only the blocks already written.

use std::collections::BTreeSet;
use std::ffi::{OsStr, OsString};
use std::fs;
use std::io::{self, ErrorKind, Read as _};
use std::os::unix::fs::{MetadataExt as _, OpenOptionsExt as _};
use std::path::Path;

use pplx_space_drive_backend::file::DISK_FILE_NAME;
use pplx_space_public_api::limits::MAX_VOLUME_MIB;

/// Counted against a volume attach for a volume whose file cannot be read: the
/// largest size a volume can be created with, so that an attach never takes an
/// unknown for nothing.
const UNREADABLE_VOLUME_BYTES: u64 = MAX_VOLUME_MIB * 1024 * 1024;

/// Counted for a layered volume that cannot be read: the bound of the largest
/// size, so that an unknown is never less than a known one.
const UNREADABLE_LAYERED_VOLUME_BYTES: u64 = layered_volume_bound(UNREADABLE_VOLUME_BYTES);

/// The record of a served layered volume, in the volume's directory.
const RECORD_FILE_NAME: &str = "server.json";
/// A larger record is not read. The code that writes it keeps this limit.
const MAX_RECORD_BYTES: u64 = 1 << 20;

/// The most that the write data and index files of a layered volume of
/// `size_bytes` take: 34/32 of the size and 20 KiB. It holds without
/// preallocation and without a failed write or a crash before indexing.
pub const fn layered_volume_bound(size_bytes: u64) -> u64 {
    size_bytes
        .saturating_add(size_bytes.div_ceil(16))
        .saturating_add(20 * 1024)
}

/// One volume, by the name of its directory in the root of its kind.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum VolumeEntry {
    /// A plain volume file.
    Plain(OsString),
    /// A layered volume.
    Layered(OsString),
}

/// What the volumes of one root may still write.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct VolumeFiles {
    /// Bytes not yet written, summed over the volumes of the root.
    pub(crate) unwritten_bytes: u64,
    /// The part of `unwritten_bytes` counted for entries that cannot be read.
    /// A new sandbox is not judged with it.
    pub(crate) unreadable_bytes: u64,
    /// Entries that could not be read and count the largest amount, and one
    /// for a root that could not be listed.
    pub(crate) unreadable_entries: u64,
    /// The root has not been listed to its end: the sum is only the last known.
    pub(crate) unlisted: bool,
    /// The volumes this listing counted. None when it did not reach the end.
    pub(crate) counted: BTreeSet<OsString>,
    /// This listing, or one cut short, saw a volume it could read. A cut one
    /// names none, so nothing is released for it.
    pub(crate) saw_volume: bool,
}

impl VolumeFiles {
    /// Nothing is known yet.
    pub(crate) fn unknown() -> Self {
        Self {
            unreadable_entries: 1,
            unlisted: true,
            ..Self::default()
        }
    }
}

/// Lists the volume files, `root/<volume>/disk.img`: each counts its length
/// minus its allocated bytes. See [`list_root`].
pub(crate) fn list_volume_files(root: &Path, previous: &VolumeFiles) -> VolumeFiles {
    list_root(root, previous, UNREADABLE_VOLUME_BYTES, plain_unwritten)
}

/// Lists the layered volumes, `root/<volume>/server.json`: each counts
/// [`layered_volume_bound`] of its size minus the allocated bytes of its
/// current write data and index files, never below zero. See [`list_root`].
pub(crate) fn list_layered_volumes(root: &Path, previous: &VolumeFiles) -> VolumeFiles {
    list_root(
        root,
        previous,
        UNREADABLE_LAYERED_VOLUME_BYTES,
        layered_unwritten,
    )
}

fn plain_unwritten(volume: &Path) -> io::Result<u64> {
    let file = fs::symlink_metadata(volume.join(DISK_FILE_NAME))?;
    if !file.is_file() {
        return Err(invalid("not a regular file"));
    }
    Ok(file.len().saturating_sub(allocated_bytes(&file)))
}

/// Only the fields needed are read; others are left alone.
fn layered_unwritten(volume: &Path) -> io::Result<u64> {
    let record = read_record(&volume.join(RECORD_FILE_NAME))?;
    let size = record
        .get("size_bytes")
        .and_then(serde_json::Value::as_u64)
        .filter(|size| *size > 0)
        .ok_or_else(|| invalid("the record has no size"))?;
    let mut written = 0_u64;
    for field in ["data", "index"] {
        // One plain name, so that the file is one of this volume.
        let name = record
            .get("write")
            .and_then(|write| write.get(field))
            .and_then(serde_json::Value::as_str)
            .filter(|name| Path::new(name).file_name() == Some(OsStr::new(name)))
            .ok_or_else(|| invalid("the record names no write file"))?;
        match fs::symlink_metadata(volume.join(name)) {
            Ok(file) if file.is_file() => {
                written = written.saturating_add(allocated_bytes(&file));
            }
            Ok(_) => return Err(invalid("a write file is not a regular file")),
            // Not made yet: nothing of it is written.
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
    }
    Ok(layered_volume_bound(size).saturating_sub(written))
}

/// Opens without following a link, and without waiting for a writer when the
/// path is a pipe.
fn read_record(path: &Path) -> io::Result<serde_json::Value> {
    let record = fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    let file = record.metadata()?;
    if !file.is_file() || file.len() > MAX_RECORD_BYTES {
        return Err(invalid("the record is no file of a readable size"));
    }
    let mut bytes = Vec::new();
    record.take(MAX_RECORD_BYTES).read_to_end(&mut bytes)?;
    Ok(serde_json::from_slice(&bytes)?)
}

/// An entry that is a link when it is checked is not followed: others may make
/// entries in a root. A directory swapped for a link after that check is.
fn entry_unwritten(
    entry: &fs::DirEntry,
    unwritten_of: fn(&Path) -> io::Result<u64>,
) -> io::Result<u64> {
    if entry.file_type()?.is_symlink() {
        return Err(invalid("the volume entry is a link"));
    }
    unwritten_of(&entry.path())
}

fn allocated_bytes(file: &fs::Metadata) -> u64 {
    file.blocks().saturating_mul(512)
}

fn invalid(what: &'static str) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, what)
}

/// A missing `root`, file or record is zero. A volume that cannot be read
/// counts `unreadable_bytes`. When `root` itself cannot be listed to its end
/// the volumes are unknown: the answer says so and keeps the larger of
/// `previous` and what was seen. The root is only read.
fn list_root(
    root: &Path,
    previous: &VolumeFiles,
    unreadable_charge: u64,
    unwritten_of: fn(&Path) -> io::Result<u64>,
) -> VolumeFiles {
    let readable =
        |files: &VolumeFiles| files.unwritten_bytes.saturating_sub(files.unreadable_bytes);
    let unlisted = |listed: VolumeFiles| {
        let unwritten_bytes = previous.unwritten_bytes.max(listed.unwritten_bytes);
        VolumeFiles {
            unwritten_bytes,
            unreadable_bytes: unwritten_bytes
                .saturating_sub(readable(previous).max(readable(&listed))),
            unreadable_entries: previous
                .unreadable_entries
                .max(listed.unreadable_entries.saturating_add(1)),
            unlisted: true,
            counted: BTreeSet::new(),
            // Counted beyond the unreadable ones: a volume that could be read.
            // One of those entries stands for an unlisted root, not a volume.
            saw_volume: previous.saw_volume
                || previous.counted.len() as u64
                    > previous
                        .unreadable_entries
                        .saturating_sub(u64::from(previous.unlisted))
                || listed.saw_volume,
        }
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
        let unwritten = match entry_unwritten(&entry, unwritten_of) {
            Ok(bytes) => {
                listed.counted.insert(entry.file_name());
                listed.saw_volume = true;
                Some(bytes)
            }
            // Nothing to count yet, or an entry of the root that is no directory.
            Err(error)
                if matches!(error.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) =>
            {
                Some(0)
            }
            Err(error) => {
                // Debug form: others may choose the name.
                tracing::warn!(volume = ?entry.file_name(), %error, "cannot read a volume; its largest size counts against volume attaches");
                None
            }
        };
        if unwritten.is_none() {
            // An attach is charged the largest amount, so it is counted.
            listed.counted.insert(entry.file_name());
            listed.unreadable_entries = listed.unreadable_entries.saturating_add(1);
            listed.unreadable_bytes = listed.unreadable_bytes.saturating_add(unreadable_charge);
        }
        listed.unwritten_bytes = listed
            .unwritten_bytes
            .saturating_add(unwritten.unwrap_or(unreadable_charge));
    }
    listed
}

#[cfg(all(test, target_os = "linux"))]
pub(crate) mod tests {
    use std::os::fd::AsRawFd as _;

    use super::*;

    /// Puts `/dev/null` in place of the open handle of the root, so that the
    /// read of its next entry fails.
    fn break_the_listing(volume: &Path) -> io::Result<u64> {
        let root = volume.parent().ok_or_else(|| invalid("no root"))?;
        let root = root.canonicalize()?;
        let null = fs::File::open("/dev/null")?;
        for handle in fs::read_dir("/proc/self/fd")?.flatten() {
            if fs::read_link(handle.path()).is_ok_and(|to| to == root) {
                let fd = handle.file_name().to_str().and_then(|fd| fd.parse().ok());
                let fd = fd.ok_or_else(|| invalid("a handle with no number"))?;
                // SAFETY: both numbers name open files, and the handle stays open.
                assert_eq!(unsafe { libc::dup2(null.as_raw_fd(), fd) }, fd);
            }
        }
        Ok(7)
    }

    /// Lists `root`, which holds one entry, taken as a volume with nothing left
    /// to write, then fails.
    pub(crate) fn list_cut_after_a_written_volume(
        root: &Path,
        previous: &VolumeFiles,
    ) -> VolumeFiles {
        list_root(root, previous, 1, |volume| {
            break_the_listing(volume).map(|_| 0)
        })
    }

    #[test]
    fn a_root_with_an_entry_that_cannot_be_read_is_unlisted() {
        let root = tempfile::tempdir().unwrap();
        fs::create_dir(root.path().join("a")).unwrap();
        let listed = list_root(root.path(), &VolumeFiles::default(), 1, break_the_listing);
        assert!(listed.unlisted);
        assert_eq!(listed.unwritten_bytes, 7);
        assert_eq!(listed.unreadable_entries, 1);
        assert!(listed.counted.is_empty());
    }
}
