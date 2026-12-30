//! The word of the writes of one volume, in a small file in memory. It can be
//! changed on a full disk: the file has its full length from the start, and a
//! change writes over it in place.
//!
//! The word is good only when no flush or check runs and nothing has failed.
//! Failed stays. A reader that finds no good word must not take the writes for good.
//!
//! A check has the last byte of the file for itself. A flush writes the word
//! only, so no flush takes the mark of a check away, however late it ends.
//! The last byte of the layout before this one was always a new line. No
//! reader of either layout takes a file of the other for one that reads.

use std::collections::BTreeSet;
use std::ffi::OsString;
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{self, Read as _, Write as _};
use std::os::unix::fs::MetadataExt as _;
use std::os::unix::fs::{FileExt as _, OpenOptionsExt as _, PermissionsExt as _};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

use tokio::sync::watch;
use uuid::Uuid;

use crate::mark::mark_is_set;

/// The words, all of one length.
const GOOD: &[u8; 6] = b"good  ";
const FLUSHING: &[u8; 6] = b"flush ";
const FAILED: &[u8; 6] = b"failed";
const PASSED: &[u8; 6] = b"passed";
/// A flush that a witness was asked about. It reads as [`RunWord::Flushing`].
const ASKED: &[u8; 6] = b"asked ";
/// The last byte: whether a check is open.
const NO_CHECK: u8 = b'.';
const CHECK_OPEN: u8 = b'!';
/// The longest boot ID that the file holds.
const BOOT_LEN: usize = 40;
/// The digits of the largest owner tag.
const TAG_LEN: usize = 20;
/// What says which format the file has.
const FORMAT: &str = " v2 ";
/// The digits of the ID of a check.
const ID_LEN: usize = 32;
/// In the place of the ID while no check has begun.
const NO_ID: &str = "--------------------------------";
/// The word, the owner tag, the boot ID, the format, the ID of the run that
/// holds the word, the ID of the last check begun and the byte that says
/// whether a check is open.
const LEN: usize = 6 + 1 + TAG_LEN + 1 + BOOT_LEN + FORMAT.len() + 2 * ID_LEN + 1;
const CHECK_AT: usize = LEN - 1;
const ID_AT: usize = CHECK_AT - ID_LEN;
/// The length of a file of format v1, which had no format and no ID.
const V1_LEN: usize = 6 + 1 + TAG_LEN + 1 + BOOT_LEN + 1;
/// The error of a file of format v1. It is refused, never read.
const OF_V1: &str = "the run word is of format v1";
/// A read of the word that gives an error is made this many times in all, with
/// a short pause in between, so that no caller waits long.
const READ_TRIES: u32 = 3;
const READ_PAUSE: Duration = Duration::from_millis(10);

/// What the holder of a [`RunMark`] has to tell a person.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WordTrouble {
    /// The word did not read, so it is not known what it says.
    Unread(io::ErrorKind),
    /// A word that must not stay could not be removed.
    NotRemoved(io::ErrorKind),
}

/// What the file of a volume says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunWord {
    /// No flush runs and nothing has failed.
    Good,
    /// A flush runs, or a process ended while one ran. A limit: a failed flush
    /// reads like this too when a disk write error keeps [`Self::Failed`] out
    /// and the process ends before it stores it.
    Flushing,
    /// A write or a flush failed.
    Failed,
    /// Another process flushes the files to hear of a lost write, or ended
    /// before it knew the answer.
    Checking,
    /// Good, and more: a check after the program's end went well.
    Passed,
}

/// How far a flush that went well shows that no write was lost. A flush that
/// failed is neither: its caller calls [`set_run_mark_failed`] and never ends
/// a check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckProof {
    /// The flush went well, and it shows that no write was lost up to the
    /// program's end.
    UpToProgramEnd,
    /// The flush went well, but it does not show that no write was lost as far
    /// as the program's end.
    NotUpToProgramEnd,
}

/// What [`end_run_mark_check_of_ended`] found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EndedCheck {
    /// The word is passed.
    Passed,
    /// The word already said failed.
    Failed,
    /// The writer left a flush that it never ended. That says neither that a
    /// write was lost nor that none was, so the word stays not good until
    /// [`settle_ended_flush`].
    UnsettledFlush,
}

/// The ID of one check of a word. Each [`begin_run_mark_check`] makes a new
/// one, and only the word gives it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CheckId(Uuid);

/// The ID of one run of a server over a word: random, and new with every
/// [`RunMark::create`] and [`RunMark::take_over`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunId(pub(crate) Uuid);

/// Which word [`remove_run_mark_unless_failed`] may remove.
#[derive(Debug, Clone, Copy)]
pub enum WordOf<'a> {
    /// Only the file that the caller holds.
    Held(&'a File),
    /// Only a word that names this run, the one that lost the write.
    Run(RunId),
}

/// A check that [`begin_run_mark_check`] stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BegunCheck {
    /// The word before the check.
    pub was: RunWord,
    /// What the end of this check names.
    pub check: CheckId,
}

/// The content of the file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Written {
    pub word: RunWord,
    pub owner_tag: u64,
    pub boot_id: String,
    /// The run that holds the word.
    pub run: RunId,
    /// The last check begun in this word, open or ended.
    pub check: Option<CheckId>,
}

/// The path of the file of a volume, beside the control socket of its server.
pub fn run_mark_path(socket: &Path, volume: Uuid) -> PathBuf {
    socket.with_file_name(format!("{volume}.run-mark"))
}

/// The file beside the word that says that a check of the serve of
/// `owner_tag` was asked for and has not begun. While it is there the word is
/// not good, whatever it says.
pub fn run_mark_unbegun_path(path: &Path, owner_tag: u64) -> PathBuf {
    let mut name = OsString::from(path);
    name.push(format!(".unbegun-{owner_tag}"));
    PathBuf::from(name)
}

/// See [`run_mark_unbegun_path`]. A look that fails counts as there.
pub fn run_mark_unbegun(path: &Path, owner_tag: u64) -> bool {
    let looked = fs::symlink_metadata(run_mark_unbegun_path(path, owner_tag));
    !matches!(looked, Err(error) if error.kind() == io::ErrorKind::NotFound)
}

/// Which making of a note stands at `path`: `None` when none does. Each
/// making gives the note a new time, also one that was there.
pub fn note_made(path: &Path) -> Option<(u64, i64, i64)> {
    let note = fs::symlink_metadata(path).ok()?;
    Some((note.ino(), note.mtime(), note.mtime_nsec()))
}

/// The files that the supervisor proved for one takeover of a device. The
/// server that takes over opens them by name, so it compares what it holds
/// with these.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Takeover {
    /// The time that the record has for this takeover, new for each one.
    pub recovery_at_ms: u64,
    pub boot_id: String,
    /// Device and inode of the data file.
    pub data: (u64, u64),
    /// Device and inode of the index file.
    pub index: (u64, u64),
}

/// The longest hand-over file.
const TAKEOVER_BYTES: u64 = 256;

/// The path of the hand-over file of a volume, beside the control socket.
pub fn takeover_path(socket: &Path, volume: Uuid) -> PathBuf {
    socket.with_file_name(format!("{volume}.takeover"))
}

/// Puts the file in place as a whole, and syncs it.
///
/// Calls for one path may overlap. Each one publishes only the file that it
/// made and synced itself, under a name of its own, and the file of the last
/// rename stays. A process that ends inside a call can leave that file behind;
/// nothing reads it.
///
/// A takeover that [`read_takeover`] would not read back, or whose boot ID is
/// empty or has a space or a new line, is an error of the kind `InvalidInput`,
/// and no file is touched.
pub fn write_takeover(path: &Path, takeover: &Takeover) -> io::Result<()> {
    let Takeover {
        recovery_at_ms: at,
        boot_id,
        data,
        index,
    } = takeover;
    let line = format!(
        "v1 {at} {} {} {} {} {boot_id}\n",
        data.0, data.1, index.0, index.1
    );
    if boot_id.is_empty() || boot_id.contains([' ', '\n']) || line.len() as u64 > TAKEOVER_BYTES {
        return Err(io::Error::from(io::ErrorKind::InvalidInput));
    }
    let pending = path.with_extension(format!("takeover.{}.pending", Uuid::now_v7().simple()));
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&pending)?;
    // The server may run as another user.
    let published = file
        .set_permissions(fs::Permissions::from_mode(0o644))
        .and_then(|()| file.write_all(line.as_bytes()))
        .and_then(|()| file.sync_all())
        .and_then(|()| fs::rename(&pending, path));
    if published.is_err() {
        // This call's own file. Its error is the one to report.
        let _ = fs::remove_file(&pending);
    }
    published?;
    let parent = path.parent().ok_or(io::ErrorKind::InvalidInput)?;
    File::open(parent)?.sync_all()
}

/// An absent file and one that does not read are errors.
pub fn read_takeover(path: &Path) -> io::Result<Takeover> {
    let mut line = String::new();
    File::open(path)?
        .take(TAKEOVER_BYTES)
        .read_to_string(&mut line)?;
    let bad = || io::Error::from(io::ErrorKind::InvalidData);
    let fields: Vec<&str> = line
        .strip_suffix('\n')
        .ok_or_else(bad)?
        .split(' ')
        .collect();
    let ["v1", at, data_dev, data_ino, index_dev, index_ino, boot_id] = fields[..] else {
        return Err(bad());
    };
    let number = |text: &str| text.parse::<u64>().map_err(|_| bad());
    Ok(Takeover {
        recovery_at_ms: number(at)?,
        boot_id: boot_id.to_owned(),
        data: (number(data_dev)?, number(data_ino)?),
        index: (number(index_dev)?, number(index_ino)?),
    })
}

fn encode(word: &[u8; 6], owner_tag: u64, boot_id: &str, run: RunId) -> io::Result<Vec<u8>> {
    // Visible ASCII: the padding below counts characters and the file is read by
    // its bytes, and a space ends the boot ID.
    if boot_id.is_empty()
        || boot_id.len() > BOOT_LEN
        || !boot_id.bytes().all(|byte| byte.is_ascii_graphic())
    {
        return Err(io::Error::from(io::ErrorKind::InvalidInput));
    }
    let mut bytes = word.to_vec();
    let run = run.0.simple();
    let rest = format!(" {owner_tag:0TAG_LEN$} {boot_id:<BOOT_LEN$}{FORMAT}{run}{NO_ID}");
    bytes.extend_from_slice(rest.as_bytes());
    bytes.push(NO_CHECK);
    Ok(bytes)
}

fn decode(bytes: &[u8]) -> Option<Written> {
    let (&check, text) = bytes.split_last().filter(|_| bytes.len() == LEN)?;
    let text = std::str::from_utf8(text).ok()?;
    let word = match text.get(..6)?.as_bytes() {
        word if word == GOOD => RunWord::Good,
        word if word == FLUSHING || word == ASKED => RunWord::Flushing,
        word if word == FAILED => RunWord::Failed,
        word if word == PASSED => RunWord::Passed,
        _ => return None,
    };
    // Failed says more than an open check.
    let word = match check {
        NO_CHECK => word,
        CHECK_OPEN if word == RunWord::Failed => word,
        CHECK_OPEN => RunWord::Checking,
        _ => return None,
    };
    let owner_tag = text.get(7..7 + TAG_LEN)?.parse().ok()?;
    let format_at = 8 + TAG_LEN + BOOT_LEN;
    let boot_id = text.get(8 + TAG_LEN..format_at)?.trim_end().to_owned();
    let run_at = format_at + FORMAT.len();
    if text.get(format_at..run_at)? != FORMAT {
        return None;
    }
    let run = RunId(Uuid::try_parse(text.get(run_at..ID_AT)?).ok()?);
    let check = match text.get(ID_AT..)? {
        NO_ID => None,
        id => Some(CheckId(Uuid::try_parse(id).ok()?)),
    };
    Some(Written {
        word,
        owner_tag,
        boot_id,
        run,
        check,
    })
}

fn open(path: &Path) -> io::Result<File> {
    open_as(path, true)
}

fn open_as(path: &Path, write: bool) -> io::Result<File> {
    let file = OpenOptions::new()
        .read(true)
        .write(write)
        .custom_flags(nix::libc::O_NOFOLLOW | nix::libc::O_NONBLOCK)
        .open(path)
        .map_err(|error| match error.raw_os_error() {
            // A link or a folder is no word, however often it is opened.
            Some(nix::libc::ELOOP | nix::libc::EISDIR) => {
                io::Error::from(io::ErrorKind::InvalidData)
            }
            _ => error,
        })?;
    if !file.metadata()?.is_file() {
        return Err(io::Error::from(io::ErrorKind::InvalidData));
    }
    Ok(file)
}

/// Makes `read` again while it gives an error that another try can end. A
/// file that is not there and one with other bytes are answers.
fn read_again<T>(mut read: impl FnMut() -> io::Result<T>) -> io::Result<T> {
    for _ in 1..READ_TRIES {
        match read() {
            Err(error)
                if !matches!(
                    error.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::InvalidData
                ) =>
            {
                thread::sleep(READ_PAUSE);
            }
            answer => return answer,
        }
    }
    read()
}

fn read_file(file: &File) -> io::Result<Written> {
    let mut bytes = [0; LEN + 1];
    let read = file.read_at(&mut bytes, 0)?;
    decode(bytes.get(..read).unwrap_or_default()).ok_or_else(|| {
        if read == V1_LEN {
            io::Error::new(io::ErrorKind::InvalidData, OF_V1)
        } else {
            io::Error::from(io::ErrorKind::InvalidData)
        }
    })
}

/// Reads the file at `path`. `None` means that there is none. A file that does
/// not read as one is an error of the kind `InvalidData`; one of format v1
/// says so. Any other error says
/// that it is not known what the file says.
pub fn read_run_mark(path: &Path) -> io::Result<Option<Written>> {
    match read_again(|| read_file(&open(path)?)) {
        Ok(written) => Ok(Some(written)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

/// [`read_run_mark`] of a file that may take no write.
pub fn look_at_run_mark(path: &Path) -> io::Result<Option<Written>> {
    match read_again(|| read_file(&open_as(path, false)?)) {
        Ok(written) => Ok(Some(written)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

/// Why a change of the word did not happen.
enum Unstored {
    /// The word did not read, so nothing was written over it.
    Unread(io::Error),
    /// The file does not read as one, and failed is in it: no reader takes it
    /// for good.
    Damaged(io::Error),
    Write(io::Error),
    /// The word is of another owner tag: it is not this server's to write.
    Others,
}

/// An error when `path` no longer names `file`: what is stored there, no one
/// who opens the path reads.
pub(crate) fn still_named(file: &File, path: &Path) -> io::Result<()> {
    let held = file.metadata()?;
    let there = fs::symlink_metadata(path)?;
    if (held.dev(), held.ino()) != (there.dev(), there.ino()) {
        return Err(io::Error::other("the file of the word was replaced"));
    }
    Ok(())
}

/// Locks the file, unless `path` no longer names it: it was replaced or
/// removed, and nobody reads what is written there.
fn lock_named(file: &File, path: &Path, limit: Option<Duration>) -> io::Result<()> {
    match limit {
        Some(limit) => lock_within(file, limit)?,
        None => file.lock()?,
    }
    let named = still_named(file, path);
    if named.is_err() {
        file.unlock()?;
    }
    named
}

/// Changes the word under the lock of the file, which holds across processes.
/// Failed stays, and a word with other bytes becomes failed: what it said is
/// lost. With `owner`, a word of another owner tag is written only with failed. A read that gives an error says nothing of the word, so only failed,
/// which needs no read, is written then.
///
/// `Ok(true)`: the file says failed now. A file that `path` no longer names
/// gives an error, whatever it took.
fn change(
    file: &File,
    path: &Path,
    word: &[u8; 6],
    owner: Option<u64>,
    limit: Option<Duration>,
) -> Result<bool, Unstored> {
    lock_named(file, path, limit).map_err(Unstored::Write)?;
    let changed = match read_again(|| read_file(file)) {
        Ok(Written {
            word: RunWord::Failed,
            ..
        }) => Ok(true),
        Ok(written) if word != FAILED && owner.is_some_and(|tag| tag != written.owner_tag) => {
            Err(Unstored::Others)
        }
        Ok(_) => file
            .write_all_at(word, 0)
            .map(|()| word == FAILED)
            .map_err(Unstored::Write),
        // The caller of another word counts the file as one it cannot write.
        Err(error) if error.kind() == io::ErrorKind::InvalidData => {
            match file.write_all_at(FAILED, 0) {
                Err(error) => Err(Unstored::Write(error)),
                Ok(()) if word == FAILED => Ok(true),
                Ok(()) => Err(Unstored::Damaged(error)),
            }
        }
        Err(error) => match word {
            FAILED => file
                .write_all_at(FAILED, 0)
                .map(|()| true)
                .map_err(Unstored::Write),
            _ => Err(Unstored::Unread(error)),
        },
    };
    let changed = changed.and_then(|failed| {
        still_named(file, path)
            .map(|()| failed)
            .map_err(Unstored::Write)
    });
    let unlocked = file.unlock().map_err(Unstored::Write);
    changed.and_then(|failed| unlocked.map(|()| failed))
}

/// Puts failed into the file of a volume. It is for a caller that heard of an
/// error and must store it before it answers. With no file it is an error.
///
/// It does not ask which serve the word is of. The caller drops a report of a
/// failure that is older than that serve: one from an earlier run would mark
/// its successor failed.
pub fn set_run_mark_failed(path: &Path) -> io::Result<()> {
    store_failed_within(path, STORE_LOCK_LIMIT)
}

fn store_failed_within(path: &Path, limit: Duration) -> io::Result<()> {
    match change(&open(path)?, path, FAILED, None, Some(limit)) {
        Ok(_) => Ok(()),
        Err(Unstored::Unread(error) | Unstored::Damaged(error) | Unstored::Write(error)) => {
            Err(error)
        }
        // Failed is written whatever the owner tag is.
        Err(Unstored::Others) => Err(io::Error::other("the word is of another serve")),
    }
}

/// Removes the word at `path` unless it reads failed, for a caller that knows
/// of a lost write and could not store it. A word of format v1, and one that
/// cannot be opened, locked or read, stays, and the call is an error.
///
/// With [`WordOf::Held`], only the file that the caller holds is removed: a
/// word that another has since put at the path stays. That file is removed
/// also when its bytes are not a word.
///
/// With [`WordOf::Run`], only a word that names that run is removed: the word
/// of a later run stays, and so do bytes that are not a word and a link in its
/// place, which name no run. No reader takes either for good.
///
/// `Ok(true)`: it was removed. `Ok(false)`: it was left, or there was none.
/// The folder is synced before `Ok(true)`, and before the `Ok(false)` of a
/// word that is not there.
pub fn remove_run_mark_unless_failed(path: &Path, of: WordOf<'_>) -> io::Result<bool> {
    let parent = path.parent().ok_or(io::ErrorKind::InvalidInput)?;
    let sync = || File::open(parent)?.sync_all();
    loop {
        // Locked to the removal, so that no holder stores failed in between.
        // `None`: there is nothing that a holder could store in. A word that
        // cannot be opened or locked for another reason stays.
        let locked = match open_as(path, false) {
            Ok(file) => {
                file.lock()?;
                Some(file)
            }
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::InvalidData
                ) =>
            {
                None
            }
            Err(error) => return Err(error),
        };
        let there = match fs::symlink_metadata(path) {
            Ok(there) => there,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                return sync().map(|()| false);
            }
            Err(error) => return Err(error),
        };
        match &locked {
            Some(file) => {
                let file = file.metadata()?;
                if (file.dev(), file.ino()) != (there.dev(), there.ino()) {
                    // Replaced while this waited: the word at the path is
                    // another.
                    continue;
                }
            }
            // Put there since the open: taken up again, so that it is locked.
            None if there.is_file() => continue,
            None => {}
        }
        if let WordOf::Held(held) = of {
            let held = held.metadata()?;
            if (held.dev(), held.ino()) != (there.dev(), there.ino()) {
                return Ok(false);
            }
        }
        if let Some(file) = &locked {
            match read_again(|| read_file(file)) {
                Ok(written) if written.word == RunWord::Failed => return Ok(false),
                Ok(written) => {
                    if matches!(of, WordOf::Run(run) if run != written.run) {
                        return Ok(false);
                    }
                }
                // Not a word, unless it is one of format v1.
                Err(error)
                    if error.kind() == io::ErrorKind::InvalidData && error.to_string() != OF_V1 =>
                {
                    if matches!(of, WordOf::Run(_)) {
                        return Ok(false);
                    }
                }
                // It may say failed.
                Err(error) => {
                    let why = format!("can't read the word, so it is kept: {error}");
                    return Err(io::Error::new(error.kind(), why));
                }
            }
        }
        // A link or a folder at the path names no run.
        if locked.is_none() && matches!(of, WordOf::Run(_)) {
            return Ok(false);
        }
        match fs::remove_file(path) {
            Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error),
            _ => {}
        }
        return sync().map(|()| true);
    }
}

/// Stores that the files are about to be flushed by another than the server
/// of the volume, a witness: that flush can take the one report of a lost
/// write with it. It is stored before the witness is asked. Gives the word
/// that was there when it was good, passed or in a flush. Only then may the
/// witness be asked for this word and [`end_run_mark_check`] follow. A failed
/// word and a check that is open stay as they are. The check has a new ID,
/// which its end names.
///
/// A witness is asked about a flush once. `None` also for a flush that one was
/// asked about before, also by a process that ended before it stored the
/// answer: a second witness can answer good for a write that the first one
/// reported lost. So on `None` no witness is asked and no good answer stored,
/// and a flush that is left stays held, or is made failed. An error means that
/// no check is stored, so the flush must not run.
pub fn begin_run_mark_check(path: &Path) -> io::Result<Option<BegunCheck>> {
    begin_run_mark_check_within(path, PASS_LOCK_LIMIT)
}

fn begin_run_mark_check_within(path: &Path, limit: Duration) -> io::Result<Option<BegunCheck>> {
    let file = open(path)?;
    lock_named(&file, path, Some(limit))?;
    let begun = read_file(&file).and_then(|written| {
        let was = match written.word {
            RunWord::Good | RunWord::Passed => written.word,
            // The word first: a process that ends here has asked nobody yet,
            // and no other process asks after it.
            RunWord::Flushing if word_bytes(&file)? == *FLUSHING => {
                file.write_all_at(ASKED, 0)?;
                written.word
            }
            RunWord::Flushing | RunWord::Failed | RunWord::Checking => return Ok(None),
        };
        let check = CheckId(Uuid::now_v7());
        // The ID first: with the check open, it is the ID of this check.
        file.write_all_at(check.0.simple().to_string().as_bytes(), ID_AT as u64)?;
        file.write_all_at(&[CHECK_OPEN], CHECK_AT as u64)?;
        if read_file(&file)?.check != Some(check) {
            return Err(io::Error::other("the ID of the check did not read back"));
        }
        Ok(Some(BegunCheck { was, check }))
    });
    let begun = begun.and_then(|was| still_named(&file, path).map(|()| was));
    let unlocked = file.unlock();
    unlocked.and(begun)
}

/// Ends a check whose flush went well. With [`CheckProof::UpToProgramEnd`] a
/// good word is then passed, with [`CheckProof::NotUpToProgramEnd`] it is
/// good. A flush or failed word stays. `owner_tag` and `boot_id` are those of
/// the serve that was checked and `check` is the ID of the check: the word of
/// another serve or check is left as it is, and the call is an error.
///
/// A failed sync or flush is never made good: its caller calls
/// [`set_run_mark_failed`], which stays for good, and never ends the check.
pub fn end_run_mark_check(
    path: &Path,
    owner_tag: u64,
    boot_id: &str,
    check: CheckId,
    proof: CheckProof,
) -> io::Result<()> {
    of_serve(path, owner_tag, boot_id, Some(check), |file, said| {
        if said != RunWord::Checking {
            return Ok(());
        }
        let word = word_bytes(file)?;
        // The word first: a process that ends here leaves the check open.
        if word == *GOOD || word == *PASSED {
            let proven = match proof {
                CheckProof::UpToProgramEnd => PASSED,
                CheckProof::NotUpToProgramEnd => GOOD,
            };
            file.write_all_at(proven, 0)?;
        }
        file.write_all_at(&[NO_CHECK], CHECK_AT as u64)
    })
}

/// Gives the word of an ended writer to the next one, `owner_tag`, as passed.
/// The caller has seen that the file is whole and that no writer ran since. A
/// word of another boot, one that is not good or passed, and one with a check
/// that has not begun stays as it is: the next writer then judges it.
///
/// It waits [`PASS_LOCK_LIMIT`] at most for the lock of the file and then is
/// an error of the kind `TimedOut`, so that no word is written later, over the
/// one of a server that runs.
pub fn pass_run_mark_on(path: &Path, owner_tag: u64, boot_id: &str) -> io::Result<()> {
    pass_run_mark_on_within(path, owner_tag, boot_id, PASS_LOCK_LIMIT)
}

fn pass_run_mark_on_within(
    path: &Path,
    owner_tag: u64,
    boot_id: &str,
    limit: Duration,
) -> io::Result<()> {
    let file = open(path)?;
    lock_named(&file, path, Some(limit))?;
    let stored = read_file(&file).and_then(|written| {
        if !matches!(written.word, RunWord::Good | RunWord::Passed)
            || written.boot_id != boot_id
            // The note names the old owner tag: a new one would not see it.
            || run_mark_unbegun(path, written.owner_tag)
        {
            return Ok(());
        }
        file.write_all_at(
            &encode(PASSED, owner_tag, boot_id, RunId(Uuid::now_v7()))?,
            0,
        )?;
        file.sync_data()
    });
    let stored = stored.and_then(|()| still_named(&file, path));
    let unlocked = file.unlock();
    stored.and(unlocked)
}

/// Closes a check that its checker left open, and takes away the note of one
/// that did not begin, for a volume at rest: what a guest wrote is in layers
/// that were proven before the rest, and no guest was given a device of it
/// since, also after a start that no caller was answered. So the word has no
/// write left to speak for. Only a word of this boot and of `owner_tag`
/// that was good or passed is closed. It becomes good, never passed: nothing
/// new was checked. Anything else stays for the next server to judge.
///
/// The caller has seen that no checker lives.
pub fn close_dead_run_mark_check(path: &Path, owner_tag: u64, boot_id: &str) -> io::Result<()> {
    let file = match open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    lock_named(&file, path, Some(PASS_LOCK_LIMIT))?;
    let closed = read_file(&file).and_then(|written| {
        if written.owner_tag != owner_tag || written.boot_id != boot_id {
            return Ok(());
        }
        let mut word = [0; 6];
        file.read_exact_at(&mut word, 0)?;
        if written.word == RunWord::Failed || (word != *GOOD && word != *PASSED) {
            return Ok(());
        }
        if written.word == RunWord::Checking {
            file.write_all_at(GOOD, 0)?;
            file.write_all_at(&[NO_CHECK], CHECK_AT as u64)?;
            file.sync_data()?;
        }
        match fs::remove_file(run_mark_unbegun_path(path, owner_tag)) {
            Err(error) if error.kind() != io::ErrorKind::NotFound => Err(error),
            _ => Ok(()),
        }
    });
    let closed = closed.and_then(|()| still_named(&file, path));
    let unlocked = file.unlock();
    closed.and(unlocked)
}

/// A server can hold the lock of its word for good, so the calls that use
/// [`lock_within`] stop waiting. It is below the time their caller waits for
/// the call, so that they write nothing after the caller has given up. A
/// create, a take over and a server's own change wait without end.
const PASS_LOCK_LIMIT: Duration = Duration::from_secs(3);

/// The wait of a store of a failure from outside the server. It is long: the
/// failure is also in memory meanwhile, and the store is worth finishing. It
/// ends, so that a server that holds the lock for good does not hold up the
/// close of its caller for good.
const STORE_LOCK_LIMIT: Duration = Duration::from_secs(30);

fn lock_within(file: &File, limit: Duration) -> io::Result<()> {
    let end = Instant::now() + limit;
    loop {
        match file.try_lock() {
            Ok(()) => return Ok(()),
            Err(TryLockError::Error(error)) => return Err(error),
            Err(TryLockError::WouldBlock) if Instant::now() >= end => {
                return Err(io::ErrorKind::TimedOut.into());
            }
            Err(TryLockError::WouldBlock) => std::thread::sleep(Duration::from_millis(5)),
        }
    }
}

/// Ends a check whose flush went well and that began when the writer had
/// ended: a good word is then passed. A failed word stays. A word left at
/// flush is not written: see [`EndedCheck::UnsettledFlush`]. A word that is
/// good with no check open is an error. It names the serve and the check as
/// [`end_run_mark_check`] does.
pub fn end_run_mark_check_of_ended(
    path: &Path,
    owner_tag: u64,
    boot_id: &str,
    check: CheckId,
) -> io::Result<EndedCheck> {
    end_run_mark_check_of_ended_within(path, owner_tag, boot_id, check, PASS_LOCK_LIMIT)
}

fn end_run_mark_check_of_ended_within(
    path: &Path,
    owner_tag: u64,
    boot_id: &str,
    check: CheckId,
    limit: Duration,
) -> io::Result<EndedCheck> {
    of_serve_within(
        path,
        owner_tag,
        boot_id,
        Some(check),
        limit,
        |file, said| {
            if said == RunWord::Failed {
                return Ok(EndedCheck::Failed);
            }
            let word = word_bytes(file)?;
            let found = if word == *FLUSHING || word == *ASKED {
                EndedCheck::UnsettledFlush
            } else if matches!(said, RunWord::Checking | RunWord::Passed) {
                EndedCheck::Passed
            } else {
                return Err(io::Error::other("no check of the word is open"));
            };
            if said == RunWord::Checking {
                // The word first: a process that ends here leaves the check open.
                if found == EndedCheck::Passed {
                    file.write_all_at(PASSED, 0)?;
                }
                file.write_all_at(&[NO_CHECK], CHECK_AT as u64)?;
            }
            Ok(found)
        },
    )
}

/// Stores the answer of a witness, a sync that reports every write lost up to
/// the program's end, for the serve of `owner_tag` and `boot_id`.
///
/// A bad answer (`witness_good` false) writes failed over whatever the word
/// says, also over good and passed, and whatever check `check` names.
///
/// A good answer settles the flush that an ended writer left, after
/// [`end_run_mark_check_of_ended`] found [`EndedCheck::UnsettledFlush`], and
/// writes passed. It is taken only for a flush that
/// [`begin_run_mark_check`] stored a witness was asked about, and only from
/// the caller that was given `Some` there: any other has no answer of its
/// own, and does not call this, so the volume stays held. Over a failed word,
/// while a check is open and with another ID than that of the last check a
/// good answer is an error.
///
/// `Ok`: the word says what the witness said.
pub fn settle_ended_flush(
    path: &Path,
    owner_tag: u64,
    boot_id: &str,
    check: CheckId,
    witness_good: bool,
) -> io::Result<()> {
    let named = witness_good.then_some(check);
    of_serve(path, owner_tag, boot_id, named, |file, said| {
        if !witness_good {
            return file.write_all_at(FAILED, 0);
        }
        match &word_bytes(file)? {
            ASKED if said == RunWord::Flushing => file.write_all_at(PASSED, 0),
            PASSED if said == RunWord::Passed => Ok(()),
            _ => Err(io::Error::other("no flush of the word is left to settle")),
        }
    })
}

/// The six bytes of the word, without the mark of a check.
fn word_bytes(file: &File) -> io::Result<[u8; 6]> {
    let mut word = [0; 6];
    file.read_exact_at(&mut word, 0)?;
    Ok(word)
}

/// Runs `then` while the lock of the word is held, so that no check of it
/// begins or ends meanwhile. It waits [`PASS_LOCK_LIMIT`] at most.
pub fn while_run_mark_locked(path: &Path, then: impl FnOnce()) -> io::Result<()> {
    let file = open(path)?;
    lock_named(&file, path, Some(PASS_LOCK_LIMIT))?;
    then();
    file.unlock()
}

/// Calls `then` with what the word says, under the lock of the file, when the
/// word is of the serve of `owner_tag` and `boot_id` and, with `check`, its
/// last check is that one.
fn of_serve<T>(
    path: &Path,
    owner_tag: u64,
    boot_id: &str,
    check: Option<CheckId>,
    then: impl FnOnce(&File, RunWord) -> io::Result<T>,
) -> io::Result<T> {
    of_serve_within(path, owner_tag, boot_id, check, PASS_LOCK_LIMIT, then)
}

fn of_serve_within<T>(
    path: &Path,
    owner_tag: u64,
    boot_id: &str,
    check: Option<CheckId>,
    limit: Duration,
    then: impl FnOnce(&File, RunWord) -> io::Result<T>,
) -> io::Result<T> {
    let file = open(path)?;
    lock_named(&file, path, Some(limit))?;
    let done = read_file(&file).and_then(|written| {
        if written.owner_tag != owner_tag || written.boot_id != boot_id {
            return Err(io::Error::other(
                "the word of the writes is of another serve",
            ));
        }
        if check.is_some_and(|check| written.check != Some(check)) {
            return Err(io::Error::other("the word is of another check"));
        }
        then(&file, written.word)
    });
    let done = done.and_then(|done| still_named(&file, path).map(|()| done));
    let unlocked = file.unlock();
    unlocked.and(done)
}

/// One flush that [`RunMark::begin_flush`] began. It goes back to
/// [`RunMark::end_flush`] or [`RunMark::flush_not_run`]. To drop it instead,
/// as a panic does, is [`RunMark::fail`]: the flush may have lost a write and
/// nobody is left to tell.
#[must_use = "a flush that is dropped without an end counts as failed"]
pub struct Flush {
    number: u64,
    /// `None` once the flush was ended.
    core: Option<Arc<Core>>,
}

impl std::fmt::Debug for Flush {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_tuple("Flush").field(&self.number).finish()
    }
}

impl Drop for Flush {
    fn drop(&mut self) {
        if let Some(core) = self.core.take() {
            core.fail();
        }
    }
}

/// What a flush that waits for earlier ones looks at.
#[derive(Clone, Copy)]
struct Progress {
    /// The number of the oldest flush under way, `u64::MAX` with none.
    oldest: u64,
    failed: bool,
}

/// A good flush whose end the word did not take.
#[derive(Clone, Copy)]
struct UnstoredEnd {
    number: u64,
    /// The number that the next flush had at that end: every flush below it
    /// had begun.
    next: u64,
}

/// Whether the answer of the flush `number`, which covers the flushes below
/// `before`, covers one of `unstored` that ended after `number` had begun.
fn covers_unstored(unstored: &Mutex<Vec<UnstoredEnd>>, number: u64, before: u64) -> bool {
    let unstored = unstored.lock().unwrap_or_else(PoisonError::into_inner);
    unstored
        .iter()
        .any(|ended| ended.number < before && ended.next > number)
}

/// Empties the word at `path`, which needs no room.
fn cut(path: &Path) -> io::Result<()> {
    let file = open(path)?;
    file.set_len(0)?;
    file.sync_all()
}

struct State {
    /// The word, held open.
    file: File,
    /// The numbers of the flushes under way.
    under_way: BTreeSet<u64>,
    /// The number of the next flush.
    next: u64,
    /// The good flushes whose end the word did not take.
    unstored: Arc<Mutex<Vec<UnstoredEnd>>>,
    failed: bool,
    /// A change could not be written.
    unwritable: bool,
    /// The word could be neither written, removed nor cut.
    left: bool,
    /// The last change found a word that did not read.
    unread: bool,
}

/// The file of a volume, held open by the server of the volume.
pub struct RunMark {
    core: Arc<Core>,
    /// See [`Self::run_id`].
    run: RunId,
    /// See [`Self::took_over_passed`].
    passed: bool,
}

/// What a [`RunMark`] shares with the flushes it began.
struct Core {
    path: PathBuf,
    /// The owner tag that this server put in the word.
    owner_tag: u64,
    state: Mutex<State>,
    progress: watch::Sender<Progress>,
    report: OnceLock<fn(&Path, WordTrouble)>,
}

impl RunMark {
    /// Makes the file with the word good, for the first start of a device.
    /// `opened` is the file that the caller keeps from that start until the
    /// volume ends well: while it is set (see [`mark_is_set`](crate::mark_is_set)),
    /// or cannot be looked at, no word is
    /// made, since an absent word then says that one was lost. A
    /// word that is there and is not good stays, and the call is an error: a
    /// failed word, a flush or a check that has not ended and a file that does
    /// not read all say that a write may be lost.
    ///
    /// The caller holds the volume's claim: with no word there, nothing else
    /// keeps two calls apart.
    pub fn create(path: &Path, owner_tag: u64, boot_id: &str, opened: &Path) -> io::Result<Self> {
        Self::create_unless(path, owner_tag, boot_id, || mark_is_set(opened))
    }

    /// [`Self::create`] for a caller that looks at that file itself: `opened`
    /// says whether it is set.
    pub fn create_unless(
        path: &Path,
        owner_tag: u64,
        boot_id: &str,
        opened: impl FnOnce() -> io::Result<bool>,
    ) -> io::Result<Self> {
        // A clear mark that root made ahead says nothing yet.
        if opened()? {
            return Err(io::Error::other("the volume was started before"));
        }
        // Locked until the rename. A holder that waits for this lock then finds
        // a file without a name, and its change fails.
        let old = match open(path) {
            Ok(old) => {
                lock_named(&old, path, None)?;
                let written = read_again(|| read_file(&old))?;
                if !matches!(written.word, RunWord::Good | RunWord::Passed)
                    || run_mark_unbegun(path, written.owner_tag)
                {
                    return Err(io::Error::other("the word of the writes is not good"));
                }
                Some(old)
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => return Err(error),
        };
        let run = RunId(Uuid::now_v7());
        let bytes = encode(GOOD, owner_tag, boot_id, run)?;
        // A name of this call's own, so that it publishes its own file only.
        let mut name = OsString::from(path);
        name.push(format!(".{}.new", Uuid::now_v7().simple()));
        let made = PathBuf::from(name);
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&made)?;
        // With no old word the caller's claim of the volume orders two starts,
        // and a name that stands is left. A link would do that by itself, but
        // the jailed server is not allowed to make one.
        let published = file.write_all_at(&bytes, 0).and_then(|()| {
            if old.is_none() {
                match fs::symlink_metadata(path) {
                    Ok(_) => return Err(io::ErrorKind::AlreadyExists.into()),
                    Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error),
                    Err(_) => {}
                }
            }
            fs::rename(&made, path)
        });
        if published.is_err() {
            let _ = fs::remove_file(&made);
        }
        published?;
        drop(old);
        Ok(Self::held(file, path, owner_tag, run, false))
    }

    /// Opens the file of an earlier server, which must say good, and writes
    /// the owner tag of this one.
    pub fn take_over(path: &Path, owner_tag: u64, boot_id: &str) -> io::Result<Self> {
        Self::take_over_after(path, owner_tag, boot_id, || {})
    }

    /// `between` runs after the word is read and before it is written.
    fn take_over_after(
        path: &Path,
        owner_tag: u64,
        boot_id: &str,
        between: impl FnOnce(),
    ) -> io::Result<Self> {
        let file = open(path)?;
        // Read and written under one lock, so that a failure that another
        // process stores in between is not written over.
        lock_named(&file, path, None)?;
        let run = RunId(Uuid::now_v7());
        let taken = read_again(|| read_file(&file)).and_then(|written| {
            if !matches!(written.word, RunWord::Good | RunWord::Passed)
                || written.boot_id != boot_id
                || run_mark_unbegun(path, written.owner_tag)
            {
                return Err(io::Error::other("the word of the writes is not good"));
            }
            between();
            let passed = written.word == RunWord::Passed && written.owner_tag == owner_tag;
            file.write_all_at(&encode(GOOD, owner_tag, boot_id, run)?, 0)?;
            still_named(&file, path)?;
            Ok(passed)
        });
        let unlocked = file.unlock();
        let passed = taken.and_then(|passed| unlocked.map(|()| passed))?;
        Ok(Self::held(file, path, owner_tag, run, passed))
    }

    fn held(file: File, path: &Path, owner_tag: u64, run: RunId, passed: bool) -> Self {
        let core = Core {
            path: path.to_owned(),
            owner_tag,
            state: Mutex::new(State {
                file,
                under_way: BTreeSet::new(),
                next: 0,
                unstored: Arc::default(),
                failed: false,
                unwritable: false,
                left: false,
                unread: false,
            }),
            progress: watch::Sender::new(Progress {
                oldest: u64::MAX,
                failed: false,
            }),
            report: OnceLock::new(),
        };
        Self {
            core: Arc::new(core),
            run,
            passed,
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.core.state()
    }

    /// Who is told of a [`WordTrouble`]. The first call counts.
    pub fn report_to(&self, report: fn(&Path, WordTrouble)) {
        let _ = self.core.report.set(report);
    }

    /// The run that this holder put in the word. A caller that may have to
    /// remove the word by its path keeps it.
    pub fn run_id(&self) -> RunId {
        self.run
    }

    /// Whether this server took the word over from a check that had passed
    /// for its own owner tag: no write was lost up to the earlier server's end.
    pub fn took_over_passed(&self) -> bool {
        self.passed
    }

    /// Before a flush of the write file begins. `None`: the volume has failed
    /// or the word did not take it, so the flush must not run, and no end of
    /// it follows. A word that a server of another owner tag took over takes
    /// no flush of this one.
    pub fn begin_flush(&self) -> Option<Flush> {
        let mut state = self.state();
        let begun = !state.failed && self.core.write(&mut state, FLUSHING);
        let flush = begun.then(|| {
            let number = state.next;
            state.next += 1;
            state.under_way.insert(number);
            Flush {
                number,
                core: Some(Arc::clone(&self.core)),
            }
        });
        self.core.publish(&state);
        flush
    }

    /// After a flush has ended. The call itself counts it out and writes the
    /// word, which is good only when no flush is under way and nothing has
    /// failed. It is done also when the answer is never awaited.
    ///
    /// The answer comes when every flush begun before this call has ended;
    /// one begun later does not extend the wait. An earlier one can hold the
    /// report of a lost write of this flush. `true`: this flush was good, the
    /// word took its end and nothing has failed by then. `false`: it must not
    /// be answered as good. [`Self::fail`], a failed flush and a word that
    /// cannot be written release every waiter with `false`.
    ///
    /// A good flush whose end the word did not take, although the volume has
    /// not failed, is answered with `false`, and so is every flush that had
    /// begun by then and whose answer covers it. The word may be read again
    /// later; that does not change these answers.
    ///
    /// A `flush` of another [`RunMark`] counts out nothing here. It is
    /// answered with `false` and fails both: this one, and by its drop the one
    /// that began it.
    ///
    /// Whoever awaits the answer must not be needed by another flush to reach
    /// its end: a caller that ends flushes one after another on one task must
    /// await the answer elsewhere.
    pub fn end_flush(
        &self,
        mut flush: Flush,
        good: bool,
    ) -> impl Future<Output = bool> + Send + use<> {
        let number = flush.number;
        let mine = self.began(&flush);
        // What is stored, whether no flush is under way, and the number that
        // the next one gets: all under way now were begun before this call.
        let (stored, clear, before, unstored) = if mine {
            let mut state = self.state();
            state.under_way.remove(&number);
            let stored = if good {
                // Written also while another flush runs: another holder of the
                // file may have put failed there.
                let word = if state.under_way.is_empty() {
                    GOOD
                } else {
                    FLUSHING
                };
                let stored = !state.failed && self.core.write(&mut state, word);
                if !stored && !state.failed {
                    let next = state.next;
                    let mut unstored = state
                        .unstored
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner);
                    unstored.push(UnstoredEnd { number, next });
                }
                stored
            } else {
                state.failed = true;
                self.core.write(&mut state, FAILED);
                false
            };
            self.core.publish(&state);
            let unstored = Arc::clone(&state.unstored);
            (stored, state.under_way.is_empty(), state.next, unstored)
        } else {
            // Its drop at the return fails the one that began it.
            self.core.fail();
            (false, true, 0, Arc::default())
        };
        let mut progress = self.core.progress.subscribe();
        if mine {
            // Ended: only now, so that a panic before here fails the volume.
            flush.core = None;
        }
        async move {
            if !stored {
                return false;
            }
            if !clear {
                let ended = progress.wait_for(|now| now.failed || now.oldest >= before);
                // An error: nothing is left that could say how they ended.
                if !ended.await.is_ok_and(|now| !now.failed) {
                    return false;
                }
            }
            !covers_unstored(&unstored, number, before)
        }
    }

    /// Whether `flush` is one that this [`RunMark`] began.
    fn began(&self, flush: &Flush) -> bool {
        flush
            .core
            .as_ref()
            .is_some_and(|core| Arc::ptr_eq(core, &self.core))
    }

    /// A flush was begun and did not run. Nothing is written: the file stays
    /// not good until a flush that did run ends well. If the writer ends
    /// first, [`end_run_mark_check_of_ended`] finds it unsettled. A `flush` of
    /// another [`RunMark`] fails both, as in [`Self::end_flush`].
    pub fn flush_not_run(&self, mut flush: Flush) {
        if !self.began(&flush) {
            self.core.fail();
            return;
        }
        let mut state = self.state();
        state.under_way.remove(&flush.number);
        self.core.publish(&state);
        drop(state);
        flush.core = None;
    }

    /// A write or a flush failed. It is in the file when this returns, unless
    /// [`Self::is_unwritable`].
    pub fn fail(&self) {
        self.core.fail();
    }

    /// Whether this process has stored or heard of a failure. It reads no file.
    pub fn has_failed(&self) -> bool {
        self.state().failed
    }

    /// Only for a [`Self::begin_flush`] that gave `None`: `Ok(true)` says that
    /// the word at the path carries another owner tag, so it was refused for
    /// that, and then alone the caller leaves out [`Self::fail`]. A flush that
    /// ran and gave an error is a lost write whoever holds the word: its
    /// caller calls [`Self::end_flush`] with false or [`Self::fail`] and never
    /// asks this. After a failure of this server the answer is `Ok(false)`.
    /// An error: the word cannot be read, so it is not known. A server of the
    /// same tag is not told apart: see [`crate::Record::owner_tag`].
    pub fn is_superseded(&self) -> io::Result<bool> {
        if self.has_failed() {
            return Ok(false);
        }
        let path = &self.core.path;
        let written = read_again(|| {
            let file = open_as(path, false)?;
            // Held over the read, so that no half-written tag is seen.
            lock_named(&file, path, None)?;
            read_file(&file)
        })?;
        Ok(written.owner_tag != self.core.owner_tag)
    }

    /// The word in the file that this server holds. A file that `path` no
    /// longer names holds none, whatever other names it has.
    fn held_word(file: &File, path: &Path) -> io::Result<Written> {
        let written = read_again(|| read_file(file))?;
        let held = file.metadata()?;
        match fs::symlink_metadata(path) {
            Ok(there) if (there.dev(), there.ino()) == (held.dev(), held.ino()) => Ok(written),
            Err(error) if error.kind() != io::ErrorKind::NotFound => Err(error),
            _ => Err(io::Error::from(io::ErrorKind::InvalidData)),
        }
    }

    /// Whether this process or the file says failed. A word that is damaged,
    /// replaced or removed counts as failed. With an error it is not known.
    pub fn is_failed(&self) -> io::Result<bool> {
        let mut state = self.state();
        if !state.failed {
            match Self::held_word(&state.file, &self.core.path) {
                Ok(written) => state.failed = written.word == RunWord::Failed,
                Err(error) if error.kind() == io::ErrorKind::InvalidData => return Ok(true),
                Err(error) => return Err(error),
            }
            self.core.publish(&state);
        }
        Ok(state.failed)
    }

    /// Whether the file says good now.
    pub fn reads_good(&self) -> bool {
        self.says_good().unwrap_or(false)
    }

    /// The same, with an error when it is not known what the file says. While
    /// another process's check is open, that error is
    /// [`io::ErrorKind::ResourceBusy`]. A word of another owner tag is not
    /// good for this server; for one of the same tag see
    /// [`crate::Record::owner_tag`].
    pub fn says_good(&self) -> io::Result<bool> {
        let state = self.state();
        if state.failed {
            return Ok(false);
        }
        match Self::held_word(&state.file, &self.core.path) {
            Ok(written) if written.word == RunWord::Checking => Err(io::Error::new(
                io::ErrorKind::ResourceBusy,
                "a check of the files is open",
            )),
            // A check that was asked for and has not begun: see
            // [`run_mark_unbegun_path`].
            Ok(written) => Ok(matches!(written.word, RunWord::Good | RunWord::Passed)
                && written.owner_tag == self.core.owner_tag
                && !run_mark_unbegun(&self.core.path, written.owner_tag)),
            Err(error) if error.kind() == io::ErrorKind::InvalidData => Ok(false),
            Err(error) => Err(error),
        }
    }

    /// A change could not be written, so the file may say good although a
    /// write has failed. Every later write and flush must fail.
    pub fn is_unwritable(&self) -> bool {
        self.state().unwritable
    }

    /// The same, and the word is still there as it was: it can read good after
    /// a failure. No request of the guest and no caller is answered then.
    pub fn is_left(&self) -> bool {
        self.core.state().left
    }
}

impl Core {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn report(&self, trouble: WordTrouble) {
        if let Some(report) = self.report.get() {
            report(&self.path, trouble);
        }
    }

    /// Tells the flushes that wait what has changed.
    fn publish(&self, state: &State) {
        self.progress.send_replace(Progress {
            oldest: state.under_way.first().copied().unwrap_or(u64::MAX),
            failed: state.failed,
        });
    }

    /// `false`: the word did not take it, or it says failed.
    fn write(&self, state: &mut State, word: &[u8; 6]) -> bool {
        match change(&state.file, &self.path, word, Some(self.owner_tag), None) {
            Ok(failed) => {
                state.unread = false;
                state.failed |= failed;
                !failed
            }
            Err(Unstored::Unread(error)) => {
                if !std::mem::replace(&mut state.unread, true) {
                    self.report(WordTrouble::Unread(error.kind()));
                }
                false
            }
            Err(Unstored::Others) => false,
            Err(Unstored::Damaged(_)) => {
                state.failed = true;
                state.unwritable = true;
                false
            }
            Err(Unstored::Write(_)) => {
                state.failed = true;
                state.unwritable = true;
                // A word that is left could be taken over, or be made good or
                // passed by another. With none, a volume that a server left
                // open is refused.
                // A server that can remove no name cuts the word instead,
                // which reads as no good word.
                if let Err(error) =
                    remove_run_mark_unless_failed(&self.path, WordOf::Held(&state.file))
                {
                    // A server that can remove no name cuts the word instead,
                    // which reads as no good word. One that stays uncut is
                    // reported all the same.
                    let cut =
                        error.kind() == io::ErrorKind::PermissionDenied && cut(&self.path).is_ok();
                    state.left = !cut;
                    self.report(WordTrouble::NotRemoved(error.kind()));
                }
                false
            }
        }
    }

    fn fail(&self) {
        let mut state = self.state();
        state.failed = true;
        self.write(&mut state, FAILED);
        self.publish(&state);
    }
}

#[cfg(test)]
#[path = "run_mark/tests.rs"]
pub(crate) mod tests;
