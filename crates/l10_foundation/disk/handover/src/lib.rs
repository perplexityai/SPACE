//! What node-manager and volume-manager hand each other to store and adopt a
//! merged layer, as files in the upload folder. For a merged layer `M`:
//!
//! - `M.merge`: the [`Note`], written by node-manager only;
//! - `M.merged`: a hard link to the merged file, made by node-manager;
//! - `M.merge-answer`: the [`Answer`], written by volume-manager only;
//! - `M.merge-holds`: the [`Holds`], written by node-manager only, by the note
//!   of an adopt. It asks to be told of a hold by a save that lasts.
//!
//! A note or answer is written whole under another name and renamed in. Each
//! side reads the other's files as untrusted: a link is not followed, only a
//! regular file of a bounded size is read, and it must be about `M`.

use std::collections::BTreeSet;
use std::fs::{self, File, OpenOptions, Permissions, TryLockError};
use std::io::{self, Read, Write};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt, fchown};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use nix::libc::{ELOOP, O_NOFOLLOW, O_NONBLOCK};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[cfg(test)]
mod tests;

const NOTE: &str = "merge";
const FILE: &str = "merged";
const ANSWER: &str = "merge-answer";
const HOLDS: &str = "merge-holds";

/// A save that holds a layer of a run for so long after the first ask is told
/// to a node-manager that left the [`Holds`].
pub const HELD_AFTER: Duration = Duration::from_secs(15 * 60);

/// The reason of the no that says so.
pub const HELD_TOO_LONG: &str = "a save has held a layer of the run for too long";

/// The most bytes of a note or an answer. A run of 255 layers is about 10 KiB.
pub const MOST_BYTES: u64 = 64 * 1024;

const UNFINISHED_AFTER: Duration = Duration::from_secs(60);

/// What node-manager asks of volume-manager for one merged layer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Note {
    pub volume_id: Uuid,
    pub merged_layer_id: Uuid,
    pub attachment_id: Uuid,
    pub fencing_token: u64,
    /// The layers that the merged one replaces, oldest first.
    pub run_layer_ids: Vec<Uuid>,
    /// Of the merged file. `None` when only an adopt is asked for again, of a
    /// layer that is stored already.
    pub content: Option<Content>,
    /// Ask the control plane to put the layer in the place of its run.
    pub adopt: bool,
    /// Clear the layer. The text is the object key, empty if none is known.
    pub clear: Option<String>,
}

/// The adopt that [`Note`] asks for, and when it was first asked.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Holds {
    pub merged_layer_id: Uuid,
    pub attachment_id: Uuid,
    pub fencing_token: u64,
    pub run_layer_ids: Vec<Uuid>,
    /// Seconds since the Unix epoch.
    pub since: u64,
}

impl Holds {
    fn is_of(&self, note: &Note) -> bool {
        self.merged_layer_id == note.merged_layer_id
            && (self.attachment_id, self.fencing_token) == (note.attachment_id, note.fencing_token)
            && self.run_layer_ids == note.run_layer_ids
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Content {
    pub size_bytes: u64,
    /// 64 lower-case hex digits.
    pub sha256: String,
}

/// What volume-manager has to say about a note. A step with no answer yet, or
/// whose call did not get through, is absent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Answer {
    pub merged_layer_id: Uuid,
    /// The claim that `registered`, `cleared` and `adopted` answer.
    pub attachment_id: Uuid,
    pub fencing_token: u64,
    pub registered: Option<Registered>,
    /// The object store holds the layer and the control plane was told.
    pub stored: bool,
    pub upload_failed: Option<UploadFailed>,
    pub cleared: Option<Cleared>,
    pub adopted: Option<Adopted>,
}

impl Answer {
    /// The answer to `note` before any step of it.
    #[must_use]
    pub fn none(note: &Note) -> Self {
        Self {
            merged_layer_id: note.merged_layer_id,
            attachment_id: note.attachment_id,
            fencing_token: note.fencing_token,
            registered: None,
            stored: false,
            upload_failed: None,
            cleared: None,
            adopted: None,
        }
    }

    /// Whether it answers the claim that `note` is made under.
    #[must_use]
    pub fn is_of(&self, note: &Note) -> bool {
        (self.attachment_id, self.fencing_token) == (note.attachment_id, note.fencing_token)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Registered {
    At {
        bucket: String,
        key: String,
    },
    /// A layer under the merged one is not in S3 yet. It is asked again.
    ParentNotBackedUp {
        reason: String,
    },
    No {
        reason: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum UploadFailed {
    Refused {
        reason: String,
    },
    /// The linked file does not have the size and digest of the note.
    OtherBytes,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Cleared {
    Cleared,
    StillHeld,
    No { reason: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Adopted {
    Adopted,
    No {
        reason: String,
    },
    /// The claim is over. This says nothing of the list: the node keeps its
    /// note.
    ClaimOver {
        reason: String,
    },
}

#[derive(Debug, thiserror::Error)]
pub enum ReadError {
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error("not a regular file")]
    NotAFile,
    #[error("the file has {found} bytes where {expected} are allowed")]
    Size { found: u64, expected: u64 },
    #[error("not a note or answer: {0}")]
    Malformed(#[from] serde_json::Error),
    #[error("the file is about layer {0}")]
    OtherLayer(Uuid),
}

/// The upload folder. It must exist: nothing here makes it.
#[derive(Debug, Clone)]
pub struct Folder(PathBuf);

impl Folder {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self(path.into())
    }

    #[must_use]
    pub fn path(&self) -> &Path {
        &self.0
    }

    fn name(&self, merged: Uuid, kind: &str) -> PathBuf {
        self.0.join(format!("{merged}.{kind}"))
    }

    /// Where the hard link to the merged file is.
    #[must_use]
    pub fn file(&self, merged: Uuid) -> PathBuf {
        self.name(merged, FILE)
    }

    /// The layers that have a note, a file or an answer. Removes what a write
    /// that never ended left behind a while ago.
    pub fn layers(&self) -> io::Result<BTreeSet<Uuid>> {
        let mut found = BTreeSet::new();
        for entry in fs::read_dir(&self.0)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some((id, kind)) = name.to_str().and_then(|name| name.split_once('.')) else {
                continue;
            };
            let Ok(id) = Uuid::try_parse(id) else {
                continue;
            };
            if [NOTE, FILE, ANSWER, HOLDS].contains(&kind) {
                found.insert(id);
            } else if kind.starts_with(NOTE) && kind.ends_with(".tmp") {
                gone_is_fine(remove_if_old(&entry))?;
            }
        }
        Ok(found)
    }

    pub fn write_note(&self, note: &Note) -> io::Result<()> {
        self.write(&self.name(note.merged_layer_id, NOTE), note)
    }

    pub fn write_answer(&self, answer: &Answer) -> io::Result<()> {
        self.write(&self.name(answer.merged_layer_id, ANSWER), answer)
    }

    /// `None` with no note.
    pub fn note(&self, merged: Uuid) -> Result<Option<Note>, ReadError> {
        let note: Option<Note> = read(&self.name(merged, NOTE))?;
        match note {
            Some(note) if note.merged_layer_id != merged => {
                Err(ReadError::OtherLayer(note.merged_layer_id))
            }
            note => Ok(note),
        }
    }

    /// `None` with no answer.
    pub fn answer(&self, merged: Uuid) -> Result<Option<Answer>, ReadError> {
        let answer: Option<Answer> = read(&self.name(merged, ANSWER))?;
        match answer {
            Some(answer) if answer.merged_layer_id != merged => {
                Err(ReadError::OtherLayer(answer.merged_layer_id))
            }
            answer => Ok(answer),
        }
    }

    /// Leaves the [`Holds`] of `note`, with `now` as its first ask, unless the
    /// one of this very adopt is there.
    pub fn keep_holds(&self, note: &Note, now: SystemTime) -> io::Result<()> {
        let path = self.name(note.merged_layer_id, HOLDS);
        if matches!(read::<Holds>(&path), Ok(Some(holds)) if holds.is_of(note)) {
            return Ok(());
        }
        let holds = Holds {
            merged_layer_id: note.merged_layer_id,
            attachment_id: note.attachment_id,
            fencing_token: note.fencing_token,
            run_layer_ids: note.run_layer_ids.clone(),
            since: now.duration_since(UNIX_EPOCH).map_or(0, |at| at.as_secs()),
        };
        self.write(&path, &holds)
    }

    /// Whether the [`Holds`] of the adopt of `note` is [`HELD_AFTER`] old at
    /// `now`. One of anything else, or that does not read, is removed.
    pub fn held_too_long(&self, note: &Note, now: SystemTime) -> io::Result<bool> {
        match read::<Holds>(&self.name(note.merged_layer_id, HOLDS)) {
            Ok(None) => Ok(false),
            Ok(Some(holds)) if holds.is_of(note) => {
                let since = UNIX_EPOCH.checked_add(Duration::from_secs(holds.since));
                let age = since.and_then(|since| now.duration_since(since).ok());
                Ok(age.is_some_and(|age| age >= HELD_AFTER))
            }
            _ => self.remove_holds(note.merged_layer_id).map(|()| false),
        }
    }

    pub fn remove_holds(&self, merged: Uuid) -> io::Result<()> {
        gone_is_fine(fs::remove_file(self.name(merged, HOLDS)))
    }

    /// The linked merged file, if it is a regular file of `size` bytes.
    pub fn open_file(&self, merged: Uuid, size: u64) -> Result<File, ReadError> {
        let file = open(&self.file(merged))?;
        let found = file.metadata()?.len();
        if found != size {
            return Err(ReadError::Size {
                found,
                expected: size,
            });
        }
        Ok(file)
    }

    /// Removes what there is of `merged`. The note goes first, so that no half
    /// of it is worked on.
    pub fn remove(&self, merged: Uuid) -> io::Result<()> {
        for kind in [NOTE, FILE, ANSWER, HOLDS] {
            match fs::remove_file(self.name(merged, kind)) {
                Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error),
                _ => {}
            }
        }
        Ok(())
    }

    /// Readable by the folder's group, which is volume-manager's.
    fn write(&self, path: &Path, value: &impl Serialize) -> io::Result<()> {
        self.write_then(path, value, |_| {})
    }

    /// `write`, with `written` run on the whole file before it takes its name.
    fn write_then(
        &self,
        path: &Path,
        value: &impl Serialize,
        written: impl FnOnce(&Path),
    ) -> io::Result<()> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let number = NEXT.fetch_add(1, Ordering::Relaxed);
        let mut unfinished = path.as_os_str().to_owned();
        unfinished.push(format!(".{}-{number}.tmp", std::process::id()));
        let unfinished = PathBuf::from(unfinished);
        let bytes = serde_json::to_vec(value)?;
        // No reader takes a longer one, so it must not replace one that it can.
        let length = bytes.len() as u64;
        if length > MOST_BYTES {
            let error = ReadError::Size {
                found: length,
                expected: MOST_BYTES,
            };
            return Err(io::Error::new(io::ErrorKind::InvalidData, error));
        }
        // Locked until the file is closed: the scan leaves it alone.
        let mut file = create_locked(&unfinished, |_| {})?;
        let renamed = (|| {
            let group = fs::metadata(&self.0)?.gid();
            if file.metadata()?.gid() != group {
                fchown(&file, None, Some(group))?;
            }
            file.set_permissions(Permissions::from_mode(0o640))?;
            file.write_all(&bytes)?;
            file.sync_all()?;
            written(&unfinished);
            fs::rename(&unfinished, path)
        })();
        if renamed.is_err() {
            // The name is this write's own; the first error is the one to say.
            drop(fs::remove_file(&unfinished));
        }
        renamed
    }
}

/// A new file at `path`, locked. A scan can take it for a leftover and remove
/// it before the lock is held, so it is made until the locked file still has
/// its name. `made` runs between the making and the lock.
fn create_locked(path: &Path, mut made: impl FnMut(&Path)) -> io::Result<File> {
    loop {
        // It fails on anything of the name, a link included, and then that is
        // not this write's to remove.
        let file = OpenOptions::new().write(true).create_new(true).open(path)?;
        made(path);
        match file.lock().and_then(|()| file.metadata()) {
            // A scan removed it before the lock was held.
            Ok(metadata) if metadata.nlink() == 0 => {}
            Ok(_) => return Ok(file),
            Err(error) => {
                drop(fs::remove_file(path));
                return Err(error);
            }
        }
    }
}

fn remove_if_old(entry: &fs::DirEntry) -> io::Result<()> {
    remove_if_old_then(entry, |_| {})
}

/// `remove_if_old`, with `looked` run once the entry is known to be old.
fn remove_if_old_then(entry: &fs::DirEntry, looked: impl FnOnce(&Path)) -> io::Result<()> {
    // Of the entry itself: a link is not followed.
    let metadata = entry.metadata()?;
    // No write leaves a directory, and one is not removed as a file is.
    if metadata.is_dir() {
        return Ok(());
    }
    let age = metadata.modified()?.elapsed();
    if !age.is_ok_and(|age| age > UNFINISHED_AFTER) {
        return Ok(());
    }
    looked(&entry.path());
    // A writer holds a lock on its file until the rename, and a dead one holds
    // none. A link or a pipe is no writer's.
    let mut options = OpenOptions::new();
    options.read(true).custom_flags(O_NOFOLLOW | O_NONBLOCK);
    let held = match metadata.is_file().then(|| options.open(entry.path())) {
        // What cannot be locked is never removed, and it does no harm there. A
        // link here took the file's place since the look above.
        Some(Err(error))
            if error.kind() == io::ErrorKind::PermissionDenied
                || error.raw_os_error() == Some(ELOOP) =>
        {
            return Ok(());
        }
        opened => opened.transpose()?,
    };
    remove_unlocked(&entry.path(), held)
}

/// Removes `path` unless a writer holds `held`, the file the scan opened there.
fn remove_unlocked(path: &Path, held: Option<File>) -> io::Result<()> {
    let Some(held) = held else {
        return fs::remove_file(path);
    };
    match held.try_lock() {
        Err(TryLockError::WouldBlock) => Ok(()),
        Err(TryLockError::Error(error)) => Err(error),
        // Another scan removed it since the open. The name may be a new file's.
        Ok(()) if held.metadata()?.nlink() == 0 => Ok(()),
        Ok(()) => fs::remove_file(path),
    }
}

/// The other side renames and removes files while this one looks at them.
fn gone_is_fine(done: io::Result<()>) -> io::Result<()> {
    match done {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        done => done,
    }
}

/// Without following a link, and without waiting on a pipe.
fn open(path: &Path) -> Result<File, ReadError> {
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(O_NOFOLLOW | O_NONBLOCK)
        .open(path)?;
    if !file.metadata()?.is_file() {
        return Err(ReadError::NotAFile);
    }
    Ok(file)
}

fn read<T: DeserializeOwned>(path: &Path) -> Result<Option<T>, ReadError> {
    let file = match open(path) {
        Ok(file) => file,
        Err(ReadError::Io(error)) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    let mut bytes = Vec::new();
    file.take(MOST_BYTES + 1).read_to_end(&mut bytes)?;
    let found = bytes.len() as u64;
    if found > MOST_BYTES {
        return Err(ReadError::Size {
            found,
            expected: MOST_BYTES,
        });
    }
    Ok(Some(serde_json::from_slice(&bytes)?))
}
