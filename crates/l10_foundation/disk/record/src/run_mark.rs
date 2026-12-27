//! The word of the writes of one volume, in a small file in memory. It can be
//! changed on a full disk: the file has its full length from the start, and a
//! change writes over it in place.
//!
//! The word is good only when no flush or check runs and nothing has failed.
//! Failed stays. A reader that finds no good word must not take the writes for good.
//!
//! A check has the last byte of the file for itself. A flush writes the word
//! only, so no flush takes the mark of a check away, however late it ends.

use std::collections::BTreeSet;
use std::ffi::OsString;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read as _, Write as _};
use std::os::unix::fs::MetadataExt as _;
use std::os::unix::fs::{FileExt as _, OpenOptionsExt as _, PermissionsExt as _};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::thread;
use std::time::Duration;

use tokio::sync::watch;
use uuid::Uuid;

/// The words, all of one length.
const GOOD: &[u8; 6] = b"good  ";
const FLUSHING: &[u8; 6] = b"flush ";
const FAILED: &[u8; 6] = b"failed";
const PASSED: &[u8; 6] = b"passed";
/// The last byte: whether a check is open.
const NO_CHECK: u8 = b'.';
const CHECK_OPEN: u8 = b'!';
/// The longest boot ID that the file holds.
const BOOT_LEN: usize = 40;
/// The digits of the largest owner tag.
const TAG_LEN: usize = 20;
/// The word, the owner tag and the boot ID, each followed by one byte: the
/// last one says whether a check is open.
const LEN: usize = 6 + 1 + TAG_LEN + 1 + BOOT_LEN + 1;
const CHECK_AT: usize = LEN - 1;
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
    /// A flush runs, or a process ended while one ran.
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

/// The content of the file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Written {
    pub word: RunWord,
    pub owner_tag: u64,
    pub boot_id: String,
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

fn encode(word: &[u8; 6], owner_tag: u64, boot_id: &str) -> io::Result<Vec<u8>> {
    // Visible ASCII: the padding below counts characters and the file is read by
    // its bytes, and a space ends the boot ID.
    if boot_id.is_empty()
        || boot_id.len() > BOOT_LEN
        || !boot_id.bytes().all(|byte| byte.is_ascii_graphic())
    {
        return Err(io::Error::from(io::ErrorKind::InvalidInput));
    }
    let mut bytes = word.to_vec();
    let rest = format!(" {owner_tag:0TAG_LEN$} {boot_id:<BOOT_LEN$}");
    bytes.extend_from_slice(rest.as_bytes());
    bytes.push(NO_CHECK);
    Ok(bytes)
}

fn decode(bytes: &[u8]) -> Option<Written> {
    let (&check, text) = bytes.split_last().filter(|_| bytes.len() == LEN)?;
    let text = std::str::from_utf8(text).ok()?;
    let word = match text.get(..6)?.as_bytes() {
        word if word == GOOD => RunWord::Good,
        word if word == FLUSHING => RunWord::Flushing,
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
    let boot_id = text.get(8 + TAG_LEN..)?.trim_end().to_owned();
    Some(Written {
        word,
        owner_tag,
        boot_id,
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
    decode(bytes.get(..read).unwrap_or_default())
        .ok_or_else(|| io::Error::from(io::ErrorKind::InvalidData))
}

/// Reads the file at `path`. `None` means that there is none. A file that does
/// not read as one is an error of the kind `InvalidData`. Any other error says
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
}

/// An error when `path` no longer names `file`: what is stored there, no one
/// who opens the path reads.
fn still_named(file: &File, path: &Path) -> io::Result<()> {
    let held = file.metadata()?;
    let there = fs::symlink_metadata(path)?;
    if (held.dev(), held.ino()) != (there.dev(), there.ino()) {
        return Err(io::Error::other("the file of the word was replaced"));
    }
    Ok(())
}

/// Locks the file, unless `path` no longer names it: it was replaced or
/// removed, and nobody reads what is written there.
fn lock_named(file: &File, path: &Path) -> io::Result<()> {
    file.lock()?;
    let named = still_named(file, path);
    if named.is_err() {
        file.unlock()?;
    }
    named
}

/// Changes the word under the lock of the file, which holds across processes.
/// Failed stays, and a word with other bytes becomes failed: what it said is
/// lost. A read that gives an error says nothing of the word, so only failed,
/// which needs no read, is written then.
///
/// `Ok(true)`: the file says failed now. A file that `path` no longer names
/// gives an error, whatever it took.
fn change(file: &File, path: &Path, word: &[u8; 6]) -> Result<bool, Unstored> {
    lock_named(file, path).map_err(Unstored::Write)?;
    let changed = match read_again(|| read_file(file)) {
        Ok(Written {
            word: RunWord::Failed,
            ..
        }) => Ok(true),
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
    match change(&open(path)?, path, FAILED) {
        Ok(_) => Ok(()),
        Err(Unstored::Unread(error) | Unstored::Damaged(error) | Unstored::Write(error)) => {
            Err(error)
        }
    }
}

/// Removes the word at `path` unless it reads failed, for a caller that knows
/// of a lost write and could not store it. A file whose bytes are not a word
/// is removed, and so is a link in its place. A word that cannot be opened,
/// locked or read stays, and the call is an error. With `held`, only the file
/// that the caller holds is removed: a word that another has since put at the
/// path stays.
///
/// `Ok(true)`: it was removed. `Ok(false)`: it was left, or there was none.
/// The folder is synced before `Ok(true)`, and before the `Ok(false)` of a
/// word that is not there.
pub fn remove_run_mark_unless_failed(path: &Path, held: Option<&File>) -> io::Result<bool> {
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
        if let Some(held) = held {
            let held = held.metadata()?;
            if (held.dev(), held.ino()) != (there.dev(), there.ino()) {
                return Ok(false);
            }
        }
        if let Some(file) = &locked {
            match read_again(|| read_file(file)) {
                Ok(written) if written.word == RunWord::Failed => return Ok(false),
                Ok(_) => {}
                Err(error) if error.kind() == io::ErrorKind::InvalidData => {}
                // It may say failed.
                Err(error) => {
                    let why = format!("can't read the word, so it is kept: {error}");
                    return Err(io::Error::new(error.kind(), why));
                }
            }
        }
        match fs::remove_file(path) {
            Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error),
            _ => {}
        }
        return sync().map(|()| true);
    }
}

/// Stores that the files are about to be flushed by another than the server
/// of the volume: that flush can take the one report of a lost write with it.
/// Gives the word that was there when it was good, passed or in a flush. Only
/// then may [`end_run_mark_check`] follow. A failed word and a check that is
/// open stay as they are. A flush that the end of a check still finds is left
/// by [`end_run_mark_check`] and made failed by
/// [`end_run_mark_check_of_ended`]. An error means that nothing is stored, so the flush
/// must not run.
pub fn begin_run_mark_check(path: &Path) -> io::Result<Option<RunWord>> {
    let file = open(path)?;
    lock_named(&file, path)?;
    let begun = read_file(&file).and_then(|written| match written.word {
        was @ (RunWord::Good | RunWord::Passed | RunWord::Flushing) => file
            .write_all_at(&[CHECK_OPEN], CHECK_AT as u64)
            .map(|()| Some(was)),
        RunWord::Failed | RunWord::Checking => Ok(None),
    });
    let begun = begun.and_then(|was| still_named(&file, path).map(|()| was));
    let unlocked = file.unlock();
    unlocked.and(begun)
}

/// Ends a check whose flush went well. With [`CheckProof::UpToProgramEnd`] a
/// good word is then passed, with [`CheckProof::NotUpToProgramEnd`] it is
/// good. A flush or failed word stays. `owner_tag` and `boot_id` are those of
/// the serve that was checked: the word of another one is left as it is, and
/// the call is an error.
///
/// A failed sync or flush is never made good: its caller calls
/// [`set_run_mark_failed`], which stays for good, and never ends the check.
pub fn end_run_mark_check(
    path: &Path,
    owner_tag: u64,
    boot_id: &str,
    proof: CheckProof,
) -> io::Result<()> {
    end_check(path, owner_tag, boot_id, proof, false)
}

/// Ends a check whose flush went well and that began when the writer had
/// ended: a good word is then passed. A word left at flush becomes failed, for
/// good: the writer never ended that flush well, and the report of a lost write
/// may be gone with it. The call is `Ok` then too, so only the word says what
/// came of it. A failed word stays. It names the serve as
/// [`end_run_mark_check`] does.
pub fn end_run_mark_check_of_ended(path: &Path, owner_tag: u64, boot_id: &str) -> io::Result<()> {
    end_check(path, owner_tag, boot_id, CheckProof::UpToProgramEnd, true)
}

fn end_check(
    path: &Path,
    owner_tag: u64,
    boot_id: &str,
    proof: CheckProof,
    ended: bool,
) -> io::Result<()> {
    let file = open(path)?;
    lock_named(&file, path)?;
    let stored = read_file(&file).and_then(|written| {
        if written.owner_tag != owner_tag || written.boot_id != boot_id {
            return Err(io::Error::other(
                "the word of the writes is of another serve",
            ));
        }
        if written.word != RunWord::Checking {
            return Ok(());
        }
        let mut word = [0; 6];
        file.read_exact_at(&mut word, 0)?;
        // The word first: a process that ends here leaves the check open.
        if ended && word == *FLUSHING {
            file.write_all_at(FAILED, 0)?;
        } else if word == *GOOD || word == *PASSED {
            let proven = match proof {
                CheckProof::UpToProgramEnd => PASSED,
                CheckProof::NotUpToProgramEnd => GOOD,
            };
            file.write_all_at(proven, 0)?;
        }
        file.write_all_at(&[NO_CHECK], CHECK_AT as u64)
    });
    let stored = stored.and_then(|()| still_named(&file, path));
    let unlocked = file.unlock();
    unlocked.and(stored)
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
    /// The last change found a word that did not read.
    unread: bool,
}

/// The file of a volume, held open by the server of the volume.
pub struct RunMark {
    core: Arc<Core>,
    /// See [`Self::took_over_passed`].
    passed: bool,
}

/// What a [`RunMark`] shares with the flushes it began.
struct Core {
    path: PathBuf,
    state: Mutex<State>,
    progress: watch::Sender<Progress>,
    report: OnceLock<fn(&Path, WordTrouble)>,
}

impl RunMark {
    /// Makes the file with the word good, for the first start of a device.
    /// `opened` is the file that the caller keeps from that start until the
    /// volume ends well: while it is there, or cannot be looked at, no word is
    /// made, since an absent word then says that one was lost. A
    /// word that is there and is not good stays, and the call is an error: a
    /// failed word, a flush or a check that has not ended and a file that does
    /// not read all say that a write may be lost.
    pub fn create(path: &Path, owner_tag: u64, boot_id: &str, opened: &Path) -> io::Result<Self> {
        match fs::symlink_metadata(opened) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
            Ok(_) => return Err(io::Error::other("the volume was started before")),
        }
        // Locked until the rename. A holder that waits for this lock then finds
        // a file without a name, and its change fails.
        let old = match open(path) {
            Ok(old) => {
                lock_named(&old, path)?;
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
        let bytes = encode(GOOD, owner_tag, boot_id)?;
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
        // With no old word there is no lock that orders two starts: a link
        // does not replace, so only one of them puts its word there.
        let published = file.write_all_at(&bytes, 0).and_then(|()| match old {
            Some(_) => fs::rename(&made, path),
            None => fs::hard_link(&made, path),
        });
        if published.is_err() || old.is_none() {
            let _ = fs::remove_file(&made);
        }
        published?;
        drop(old);
        Ok(Self::held(file, path, false))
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
        lock_named(&file, path)?;
        let taken = read_again(|| read_file(&file)).and_then(|written| {
            if !matches!(written.word, RunWord::Good | RunWord::Passed)
                || written.boot_id != boot_id
                || run_mark_unbegun(path, written.owner_tag)
            {
                return Err(io::Error::other("the word of the writes is not good"));
            }
            between();
            let passed = written.word == RunWord::Passed && written.owner_tag == owner_tag;
            file.write_all_at(&encode(GOOD, owner_tag, boot_id)?, 0)?;
            still_named(&file, path)?;
            Ok(passed)
        });
        let unlocked = file.unlock();
        let passed = taken.and_then(|passed| unlocked.map(|()| passed))?;
        Ok(Self::held(file, path, passed))
    }

    fn held(file: File, path: &Path, passed: bool) -> Self {
        let core = Core {
            path: path.to_owned(),
            state: Mutex::new(State {
                file,
                under_way: BTreeSet::new(),
                next: 0,
                unstored: Arc::default(),
                failed: false,
                unwritable: false,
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

    /// Whether this server took the word over from a check that had passed
    /// for its own owner tag: no write was lost up to the earlier server's end.
    pub fn took_over_passed(&self) -> bool {
        self.passed
    }

    /// Before a flush of the write file begins. `None`: the volume has failed
    /// or the word did not take it, so the flush must not run, and no end of
    /// it follows.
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
        if !mine {
            self.core.fail();
        }
        let mut state = self.state();
        let stored = mine && {
            state.under_way.remove(&number);
            if good {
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
            }
        };
        // All under way now were begun before this call.
        let (before, clear) = (state.next, state.under_way.is_empty());
        let unstored = Arc::clone(&state.unstored);
        self.core.publish(&state);
        let mut progress = self.core.progress.subscribe();
        drop(state);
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
    /// first, [`end_run_mark_check_of_ended`] makes it failed. A `flush` of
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

    /// The same, with an error when it is not known what the file says.
    pub fn says_good(&self) -> io::Result<bool> {
        let state = self.state();
        if state.failed {
            return Ok(false);
        }
        match Self::held_word(&state.file, &self.core.path) {
            // A check that was asked for and has not begun: see
            // [`run_mark_unbegun_path`].
            Ok(written) => Ok(matches!(written.word, RunWord::Good | RunWord::Passed)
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
        match change(&state.file, &self.path, word) {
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
                if let Err(error) = remove_run_mark_unless_failed(&self.path, Some(&state.file)) {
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
