//! What a later server has to know of a volume's writes besides the word: a
//! write was refused for a full disk, or serving failed. A save must not be
//! taken for good after either, whichever server it asks.
//!
//! The file is in memory beside the word, has its full length from the start and
//! is written over in place. A flag only goes from no to yes. Anything that is
//! not exactly one of the four words of this boot is "not known", never "no":
//! that is also what a torn write reads as.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read as _};
use std::os::unix::fs::{FileExt as _, OpenOptionsExt as _};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

use uuid::Uuid;

use crate::run_mark::{RunMark, still_named};

/// The words: (refused for room, serving failed). All of one length.
const WORDS: [(&[u8; 5], bool, bool); 4] = [
    (b"none ", false, false),
    (b"room ", true, false),
    (b"serve", false, true),
    (b"both ", true, true),
];
/// The longest boot ID that the file holds.
const BOOT_LEN: usize = 40;
/// The word and the boot ID, each followed by one byte.
const LEN: usize = 5 + 1 + BOOT_LEN + 1;

#[must_use]
pub fn refused_mark_path(socket: &Path, volume: Uuid) -> PathBuf {
    socket.with_file_name(format!("{volume}.refused-mark"))
}

fn encode(room: bool, serve: bool, boot_id: &str) -> io::Result<Vec<u8>> {
    if boot_id.is_empty() || boot_id.len() > BOOT_LEN {
        return Err(io::Error::from(io::ErrorKind::InvalidInput));
    }
    let word = WORDS
        .iter()
        .find(|(_, r, s)| (*r, *s) == (room, serve))
        .map_or(&b"both "[..], |(word, ..)| &word[..]);
    let mut bytes = word.to_vec();
    bytes.push(b' ');
    bytes.extend_from_slice(format!("{boot_id:<BOOT_LEN$}\n").as_bytes());
    Ok(bytes)
}

/// The open file and its flags, if it is a whole mark of this boot.
fn read(path: &Path, boot_id: &str) -> io::Result<(File, bool, bool)> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(nix::libc::O_NOFOLLOW | nix::libc::O_NONBLOCK)
        .open(path)?;
    if !file.metadata()?.is_file() {
        return Err(io::Error::from(io::ErrorKind::InvalidData));
    }
    let mut bytes = Vec::with_capacity(LEN + 1);
    (&file).take(LEN as u64 + 1).read_to_end(&mut bytes)?;
    let (room, serve) = decode(&bytes, boot_id)?;
    Ok((file, room, serve))
}

/// The flags of a whole mark of this boot.
fn decode(bytes: &[u8], boot_id: &str) -> io::Result<(bool, bool)> {
    for (_, room, serve) in WORDS {
        if bytes == encode(room, serve, boot_id)? {
            return Ok((room, serve));
        }
    }
    Err(io::Error::from(io::ErrorKind::InvalidData))
}

/// Whether the mark at `path` says that a write was refused for room. `false`
/// also when it is not known.
#[must_use]
pub fn says_refused_for_room(path: &Path, boot_id: &str) -> bool {
    matches!(read(path, boot_id), Ok((_, true, _)))
}

/// Makes a clear mark. A file that is there stays as it is. Only for a volume
/// that no server has had in this boot: for any other, a missing mark has to
/// stay "not known".
///
/// # Errors
///
/// When the file cannot be made or written.
pub fn make_refused_mark(path: &Path, boot_id: &str) -> io::Result<()> {
    let bytes = encode(false, false, boot_id)?;
    let made = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path);
    match made {
        Ok(file) => file.write_all_at(&bytes, 0),
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => Ok(()),
        Err(error) => Err(error),
    }
}

#[derive(Default)]
struct Flags {
    room: bool,
    serve: bool,
    /// The file says both flags above.
    stored: bool,
}

/// The mark as its server holds it.
pub struct RefusedMark {
    /// None: what an earlier server saw is not known.
    file: Option<File>,
    path: PathBuf,
    boot_id: String,
    word: Arc<RunMark>,
    flags: Mutex<Flags>,
}

impl RefusedMark {
    /// Opens the mark, keeping what it says. With `earlier_server` false, a
    /// missing mark and one of another boot are made anew. It never fails: a
    /// mark that cannot be had says "not known".
    #[must_use]
    pub fn open(path: &Path, boot_id: &str, earlier_server: bool, word: Arc<RunMark>) -> Self {
        let mut found = read(path, boot_id);
        if found.is_err() && !earlier_server {
            found = match fs::remove_file(path) {
                Err(error) if error.kind() != io::ErrorKind::NotFound => Err(error),
                _ => make_refused_mark(path, boot_id).and_then(|()| read(path, boot_id)),
            };
        }
        let (file, room, serve) = match found {
            Ok((file, room, serve)) => (Some(file), room, serve),
            Err(_) => (None, false, false),
        };
        Self {
            file,
            path: path.to_owned(),
            boot_id: boot_id.to_owned(),
            word,
            flags: Mutex::new(Flags {
                room,
                serve,
                stored: true,
            }),
        }
    }

    /// Stores that a write is refused for room. Call it before the answer.
    /// False: it is not stored, the word says failed, and the write must be
    /// answered with an I/O error.
    #[must_use]
    pub fn note_room(&self) -> bool {
        self.note(true, false)
    }

    /// The same for serving that failed.
    #[must_use]
    pub fn note_serve(&self) -> bool {
        self.note(false, true)
    }

    fn note(&self, room: bool, serve: bool) -> bool {
        let mut flags = self.flags.lock().unwrap_or_else(PoisonError::into_inner);
        let new = (room && !flags.room) || (serve && !flags.serve);
        flags.room |= room;
        flags.serve |= serve;
        if new || !flags.stored {
            flags.stored = self.store(flags.room, flags.serve).is_ok();
        }
        // Also for a flag that was stored before: a file that left its name is
        // not read again.
        let named = |file| still_named(file, &self.path).is_ok();
        let stored = flags.stored && self.file.as_ref().is_some_and(named);
        if !stored {
            self.word.fail();
        }
        stored
    }

    fn store(&self, room: bool, serve: bool) -> io::Result<()> {
        // A file that is not known stays so: a word written now would say "no"
        // of the flag that an earlier server may have set.
        let Some(file) = &self.file else {
            return Ok(());
        };
        // Another handle of the file may have stored a flag, which stays.
        file.lock()?;
        let mut bytes = [0; LEN];
        let stored = file
            .read_exact_at(&mut bytes, 0)
            .and_then(|()| decode(&bytes, &self.boot_id))
            .and_then(|(was_room, was_serve)| {
                let bytes = encode(room || was_room, serve || was_serve, &self.boot_id)?;
                file.write_all_at(&bytes, 0)?;
                still_named(file, &self.path)
            });
        let unlocked = file.unlock();
        stored.and(unlocked)
    }

    /// `None`: not known.
    #[must_use]
    pub fn refused_for_room(&self) -> Option<bool> {
        let flags = self.flags.lock().unwrap_or_else(PoisonError::into_inner);
        (flags.room || self.file.is_some()).then_some(flags.room)
    }

    /// `None`: not known.
    #[must_use]
    pub fn serve_failed(&self) -> Option<bool> {
        let flags = self.flags.lock().unwrap_or_else(PoisonError::into_inner);
        (flags.serve || self.file.is_some()).then_some(flags.serve)
    }
}

#[cfg(test)]
mod tests;
