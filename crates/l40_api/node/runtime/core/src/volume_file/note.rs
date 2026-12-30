//! The bytes of a note, and how they are read and replaced.

use std::fmt::Display;
use std::fs::{self, File};
use std::io::{self, Read as _, Write as _};
use std::os::unix::fs::MetadataExt as _;
use std::path::Path;

use rustix::fs::{AtFlags, Mode, OFlags, openat, renameat, unlinkat};
use serde::{Deserialize, Serialize};

use crate::volume_slot::record::RecordError;

/// The name of the note in the drive's kept directory. The drive uses other
/// names there.
pub const NOTE_FILE: &str = "note.json";

/// The name a new note is written under before it takes the note's name.
pub(super) const PENDING_FILE: &str = "note.json.pending";

const VERSION: u32 = 1;

/// The most bytes a note has. A longer file is not read.
const MAX_BYTES: u64 = 4096;

/// What of a drive has begun and not ended.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Ending {
    Discard,
    Delete,
}

/// What the node wrote down of one volume's file.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Note {
    version: u32,
    /// The highest command counter that was written down.
    pub counter: u64,
    /// The operation of the command with that counter.
    pub operation_id: String,
    // Named so that a note without the field is refused, not read as `None`.
    #[serde(deserialize_with = "Option::deserialize")]
    pub begun: Option<Ending>,
}

impl Note {
    pub(super) fn new(counter: u64, operation_id: &str, begun: Option<Ending>) -> Self {
        Self {
            version: VERSION,
            counter,
            operation_id: operation_id.to_owned(),
            begun,
        }
    }
}

/// The note in the directory that `kept` is open on, or `None` when there is none there and that
/// directory is at `kept_path`. Whatever else is at the name is refused: it is never taken for no
/// note.
pub(super) fn read(kept_path: &Path, kept: &File) -> Result<Option<Note>, RecordError> {
    in_place(kept_path, kept)?;
    let Some(file) = open(kept_path, kept)? else {
        return Ok(None);
    };
    if !file.metadata().map_err(unreadable)?.is_file() {
        return Err(unreadable("the note is not a regular file"));
    }
    let mut bytes = Vec::new();
    file.take(MAX_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(unreadable)?;
    if bytes.len() as u64 > MAX_BYTES {
        return Err(unreadable("the note is too long"));
    }
    let note = serde_json::from_slice::<Note>(&bytes).ok();
    if note.is_none() {
        return Err(unreadable("the note is cut short or not of a known form"));
    }
    if note.as_ref().is_some_and(|note| note.version != VERSION) {
        return Err(unreadable("the note has an unknown version"));
    }
    Ok(note)
}

// The note's file in the locked directory. That there is none counts only when the locked directory
// is still at its path, also when it left after the caller looked.
pub(super) fn open(kept_path: &Path, kept: &File) -> Result<Option<File>, RecordError> {
    // Follows no link, and does not wait for the writer of a pipe.
    let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC;
    match openat(kept, NOTE_FILE, flags, Mode::empty()) {
        Ok(file) => Ok(Some(file.into())),
        Err(rustix::io::Errno::NOENT) => in_place(kept_path, kept).map(|()| None),
        Err(error) => Err(unreadable(io::Error::from(error))),
    }
}

// The lock is on the directory that was at the path when it was taken. In
// another one, the lack of a note says nothing.
fn in_place(kept_path: &Path, kept: &File) -> Result<(), RecordError> {
    let held = kept.metadata().map_err(unreadable)?;
    let found = fs::symlink_metadata(kept_path).map_err(unreadable)?;
    if (held.dev(), held.ino()) != (found.dev(), found.ino()) {
        return Err(unreadable("the locked directory is not at its path"));
    }
    Ok(())
}

/// Replaces the note in the directory that `kept` is open on. It is an error when that directory is
/// no longer at `kept_path`; the new note is then in the directory all the same.
pub(super) fn write(kept_path: &Path, kept: &File, note: &Note) -> Result<(), RecordError> {
    let mut bytes = serde_json::to_vec(note).map_err(|error| RecordError::Write(error.into()))?;
    bytes.push(b'\n');
    if bytes.len() as u64 > MAX_BYTES {
        return Err(RecordError::Write(io::Error::new(
            io::ErrorKind::InvalidInput,
            "the note would be too long to read",
        )));
    }
    replace(kept, &bytes).map_err(RecordError::Write)?;
    // The note went into the locked directory. After a swap the next command looks in another one.
    in_place(kept_path, kept)
}

fn replace(kept: &File, bytes: &[u8]) -> io::Result<()> {
    remove_leftover(kept)?;
    let flags = OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::CLOEXEC;
    let mut file = File::from(openat(kept, PENDING_FILE, flags, Mode::RUSR | Mode::WUSR)?);
    file.write_all(bytes)?;
    synced(&file)?;
    renameat(kept, PENDING_FILE, kept, NOTE_FILE)?;
    // The rename is durable only when the directory is.
    synced(kept)?;
    Ok(())
}

// A write that was cut short leaves the one pending name. What is there is
// removed, never followed.
fn remove_leftover(kept: &File) -> io::Result<()> {
    match unlinkat(kept, PENDING_FILE, AtFlags::empty()) {
        Ok(()) | Err(rustix::io::Errno::NOENT) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

// The one place that syncs. The test build notes each sync that was done, so
// that a test sees a missing one.
fn synced(file: &File) -> io::Result<()> {
    file.sync_all()?;
    #[cfg(test)]
    {
        let directory = file.metadata()?.is_dir();
        SYNCS.with_borrow_mut(|syncs| syncs.push(directory));
    }
    Ok(())
}

#[cfg(test)]
thread_local! {
    // The syncs that the thread did, in order: whether each was of a
    // directory.
    pub(super) static SYNCS: std::cell::RefCell<Vec<bool>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

fn unreadable(error: impl Display) -> RecordError {
    RecordError::Unreadable(error.to_string())
}
