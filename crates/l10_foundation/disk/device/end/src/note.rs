//! The note that a stop was sent, and the lock that lets one process at a time
//! end the device.

use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read},
    num::NonZeroU64,
    os::unix::fs::{FileExt, MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU8, Ordering},
        mpsc::{Receiver, RecvTimeoutError, channel},
    },
    thread,
    time::Duration,
};

use rustix::fs::{FlockOperation, OFlags, flock};
use tokio::time::Instant;

use crate::{EndFailure, EndOutcome, EndRequest, IoStep, NoteFault, NoteState};

const NOTE_FILE: &str = "stop-sent";
/// Where the next note is written before it takes the place of the old one.
const NEW_NOTE_FILE: &str = "stop-sent.new";
const LOCK_FILE: &str = "stop-lock";
const NOTE_SIZE: usize = 4096;
const FORMAT: &str = "ublk-stop-sent-1";
/// The file that holds the id of the running boot.
pub(crate) const BOOT_ID: &str = "/proc/sys/kernel/random/boot_id";

/// `ETIMEDOUT` of Linux: a stop that would go out after the limit.
const LATE: i32 = 110;
/// `EIO`, for a fault that has no number of its own.
const NO_NUMBER: i32 = 5;

/// Makes the files that the end of a device needs, `stop-sent`,
/// `stop-sent.new` and `stop-lock`, in the directory `note_dir`, which must exist.
///
/// Call it before the device is first given out. A full file system then fails
/// here and not at the end of the device: the first note goes into the space of
/// `stop-sent.new`, and each later one finds the space of the note before it,
/// where the file system can swap two names. Where it cannot, a later note
/// needs free space, and without it no stop is sent until there is some.
/// It is safe to repeat, and it keeps a note that is there. `stop-lock` is
/// never removed, because a second file under that name would let two processes
/// end one device.
///
/// It fails with [`io::ErrorKind::WouldBlock`] if `stop-sent` does not have its
/// full size while another process ends the device.
pub fn prepare_end(note_dir: &Path) -> io::Result<()> {
    let create = create_options();
    let lock = create.open(note_dir.join(LOCK_FILE))?;
    let note = create.open(note_dir.join(NOTE_FILE))?;
    let has_note = is_whole(&note)?;
    let new_path = note_dir.join(NEW_NOTE_FILE);
    if !has_note || !File::open(&new_path).is_ok_and(|new| is_whole(&new).unwrap_or(false)) {
        match lock_now(&lock) {
            // The program that ends the device writes the next note itself.
            Err(error) if has_note && error.kind() == io::ErrorKind::WouldBlock => {}
            locked => {
                locked?;
                let filled = fill(&note).and_then(|()| fill(&create.open(&new_path)?));
                // A child that another thread starts now has a copy of the open
                // file, and would keep a lock that is only closed.
                flock(&lock, FlockOperation::Unlock)?;
                filled?;
            }
        }
    }
    note.sync_all()?;
    lock.sync_all()?;
    File::open(note_dir)?.sync_all()
}

/// Gives the file its full size and keeps what it holds.
fn fill(note: &File) -> io::Result<()> {
    note.write_all_at(&read_page(note)?, 0)?;
    note.sync_all()
}

/// True if the file has its full size and the blocks for it.
fn is_whole(note: &File) -> io::Result<bool> {
    let size = NOTE_SIZE as u64;
    let metadata = note.metadata()?;
    Ok(metadata.len() >= size && metadata.blocks().saturating_mul(512) >= size)
}

fn open_options(write: bool) -> OpenOptions {
    let mut options = OpenOptions::new();
    options
        .read(true)
        .write(write)
        .custom_flags(OFlags::NOFOLLOW.bits().cast_signed());
    options
}

fn create_options() -> OpenOptions {
    let mut options = open_options(true);
    options.create(true).truncate(false).mode(0o600);
    options
}

fn lock_now(lock: &File) -> io::Result<()> {
    Ok(flock(lock, FlockOperation::NonBlockingLockExclusive)?)
}

fn read_page(note: &File) -> io::Result<Vec<u8>> {
    let mut page = Vec::with_capacity(NOTE_SIZE);
    note.take(NOTE_SIZE as u64).read_to_end(&mut page)?;
    page.resize(NOTE_SIZE, 0);
    Ok(page)
}

/// Takes the device's lock. It fails with [`io::ErrorKind::WouldBlock`] while
/// another process has it.
///
/// It makes the lock for a device that [`prepare_end`] did not run for. Two
/// processes that do so get the same file, because it is never removed.
pub(crate) fn lock_device(note_dir: &Path) -> io::Result<File> {
    let path = note_dir.join(LOCK_FILE);
    let lock = match open_options(false).open(&path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            fs::create_dir_all(note_dir)?;
            create_options().open(&path)?
        }
        opened => opened?,
    };
    lock_now(&lock)?;
    Ok(lock)
}

/// Settles whether a note takes its place or the call no longer waits for it.
/// Only the first of the two happens, so a write that is given up on in time
/// never leaves a note, however long it goes on.
#[derive(Clone, Default)]
struct Turn(Arc<AtomicU8>);

impl Turn {
    const OPEN: u8 = 0;
    const PLACED: u8 = 1;
    const GIVEN_UP: u8 = 2;

    fn try_set(&self, to: u8) -> bool {
        self.0
            .compare_exchange(Self::OPEN, to, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }
}

/// The note of one device. Only the holder of the device's lock changes it.
pub(crate) struct Note {
    path: PathBuf,
    /// What this call writes.
    page: Vec<u8>,
    /// Why this call can write no note, and so sends no stop.
    blocked: Option<NoteFault>,
    has_lock: bool,
    /// The file says that a stop was sent to this device in this boot, or it is
    /// damaged and may have said so.
    from_before: bool,
    /// The file holds something that is not a whole note.
    damaged: bool,
    /// The note of this call is in its place, or can still come there.
    placed: bool,
    stop_sent: bool,
    /// `stop_sent` as it was before the last [`Note::before_stop`].
    earlier_sent: bool,
    /// What kept the last stop back, or keeps the next call from one.
    fault: Option<NoteFault>,
    /// How long the answer may wait for the note to be cleared.
    patience: Duration,
    /// No wait for the clearing goes past this, however long the calls to the
    /// device took.
    answer_by: Option<Instant>,
    /// A write that nobody waits for any more and that goes on.
    late: Option<Receiver<io::Result<()>>>,
}

impl Note {
    pub(crate) fn open(request: &EndRequest, boot_id: &Path, no_lock: Option<NoteFault>) -> Self {
        let path = request.note_dir.join(NOTE_FILE);
        let boot = fs::read_to_string(boot_id).ok();
        let boot = boot.as_deref().map(str::trim).filter(|id| !id.is_empty());
        let device = format!("{} {}", request.owner_tag, request.dev_id);
        // A note that is there and cannot be read may be one for this device.
        let (old, not_read) = match read_note(&path) {
            Ok(old) => (old, None),
            Err(error) => (Vec::new(), Some(to_fault(&error))),
        };
        let content = read_content(&old, boot, &device);
        let mut page = format!("{FORMAT} {} {device} end\n", boot.unwrap_or_default()).into_bytes();
        page.resize(NOTE_SIZE, 0);
        Self {
            path,
            page,
            blocked: no_lock
                .or(not_read)
                .or(boot.is_none().then_some(NoteFault::BootNotKnown)),
            has_lock: no_lock.is_none(),
            from_before: matches!(content, Content::ThisDevice | Content::Damaged),
            damaged: content == Content::Damaged,
            placed: false,
            stop_sent: false,
            earlier_sent: false,
            fault: None,
            patience: (request.limit / 8).min(Duration::from_millis(250)),
            answer_by: None,
            late: None,
        }
    }

    pub(crate) fn answer_by(&mut self, at: Instant) {
        self.answer_by = Some(at);
    }

    /// What is left for one wait of [`Note::settle`].
    fn settle_wait(&self) -> Duration {
        self.answer_by.map_or(self.patience, |by| {
            self.patience
                .min(by.saturating_duration_since(Instant::now()))
        })
    }

    /// A write that never ends, as on a file system that hangs.
    #[cfg(test)]
    pub(crate) fn hang_a_write(&mut self) -> std::sync::mpsc::Sender<io::Result<()>> {
        let (done, late) = channel();
        self.late = Some(late);
        done
    }

    pub(crate) fn is_from_before(&self) -> bool {
        self.from_before
    }

    pub(crate) fn stop_sent(&self) -> bool {
        self.stop_sent
    }

    /// Writes and syncs the note of the stop that comes next. If it fails, that
    /// stop must not go out. It can run more than once in a call.
    ///
    /// It waits for the write until `deadline`, because no stop goes out
    /// without its note. The driver sends nothing after that either, and its
    /// answer would not say so.
    pub(crate) fn before_stop(&mut self, deadline: Instant) -> io::Result<()> {
        self.earlier_sent = self.stop_sent;
        let late = || Err(io::Error::from_raw_os_error(LATE));
        if Instant::now() >= deadline {
            return late();
        }
        self.fault = self.blocked.or_else(|| self.write(deadline).err());
        let errno = match self.fault {
            None if Instant::now() < deadline => {
                self.stop_sent = true;
                return Ok(());
            }
            None | Some(NoteFault::Io { errno: None }) => return late(),
            Some(NoteFault::Io { errno } | NoteFault::NoLock { errno }) => {
                errno.unwrap_or(NO_NUMBER)
            }
            Some(_) => NO_NUMBER,
        };
        Err(io::Error::from_raw_os_error(errno))
    }

    fn write(&mut self, deadline: Instant) -> Result<(), NoteFault> {
        let turn = Turn::default();
        let (page, writer) = (self.page.clone(), turn.clone());
        let patience = deadline.saturating_duration_since(Instant::now());
        let written = self.in_time(patience, move |path| write_note(path, &page, &writer));
        // True also for a write that failed after its rename.
        self.placed |= !turn.try_set(Turn::GIVEN_UP);
        written.map_err(|error| to_fault(&error))?;
        self.damaged = false;
        Ok(())
    }

    /// Keeps or clears the note, as `outcome` asks for. Once a stop was sent
    /// the note stays until the device is over, or until the driver answers a
    /// stop with an error: no stop is then out. A device that lives after a stop
    /// that was answered well must get no second one from a later call.
    pub(crate) fn settle(&mut self, outcome: EndOutcome) -> NoteState {
        if let EndOutcome::Failed(EndFailure::Io {
            step: IoStep::Stop, ..
        }) = outcome
        {
            self.stop_sent = self.earlier_sent;
        }
        // A note of another tag or number stays: the call may have been given
        // the wrong one. `GoneUnlocked` does not show that the device is over.
        let clear = match outcome {
            EndOutcome::Gone
            | EndOutcome::StoppedNotFreed
            | EndOutcome::Failed(EndFailure::Io {
                step: IoStep::StopRefused,
                ..
            }) => self.placed || self.from_before,
            // Written for a stop that never went out.
            _ => self.placed && !self.stop_sent && !self.from_before,
        };
        if clear && self.has_lock {
            if let Some(late) = self.late.take()
                && let Err(RecvTimeoutError::Timeout) = late.recv_timeout(self.settle_wait())
            {
                self.late = Some(late);
            }
            match self.in_time(self.settle_wait(), clear_note) {
                Err(error) if !self.is_empty() => {
                    self.fault = Some(NoteFault::NotCleared {
                        errno: error.raw_os_error(),
                    });
                }
                _ => self.damaged = false,
            }
        }
        match self.fault {
            Some(fault) => NoteState::NotWritten(fault),
            None if self.stop_sent => NoteState::Written,
            None if self.damaged => NoteState::NotWritten(NoteFault::Damaged),
            None => NoteState::NotWritten(self.blocked.unwrap_or(NoteFault::NoStopSent)),
        }
    }

    /// True if no note is there and none can still come. A read that does not
    /// end in time shows neither.
    fn is_empty(&mut self) -> bool {
        if self.late.is_some() {
            return false;
        }
        let (done, result) = channel();
        let path = self.path.clone();
        let reader = thread::Builder::new().spawn(move || {
            // Nobody listens once the wait is over.
            drop(done.send(read_note(&path)));
        });
        reader.is_ok()
            && matches!(
                result.recv_timeout(self.settle_wait()),
                Ok(Ok(page)) if page.iter().all(|byte| *byte == 0)
            )
    }

    /// Changes the note in a thread and waits for it as long as `patience`, so
    /// that a file system that hangs does not keep the answer back. While one
    /// write is late, no other starts and none waits.
    fn in_time(
        &mut self,
        patience: Duration,
        write: impl FnOnce(&Path) -> io::Result<()> + Send + 'static,
    ) -> io::Result<()> {
        if let Some(late) = self.late.take()
            && let Err(RecvTimeoutError::Timeout) = late.recv_timeout(Duration::ZERO)
        {
            self.late = Some(late);
            return Err(io::ErrorKind::TimedOut.into());
        }
        let (done, result) = channel();
        let path = self.path.clone();
        thread::Builder::new().spawn(move || {
            // The receiver is gone only when the process is about to exit.
            drop(done.send(write(&path)));
        })?;
        match result.recv_timeout(patience) {
            Ok(written) => written,
            Err(RecvTimeoutError::Timeout) => {
                self.late = Some(result);
                Err(io::ErrorKind::TimedOut.into())
            }
            Err(RecvTimeoutError::Disconnected) => Err(io::Error::other("the writer died")),
        }
    }
}

/// Puts a whole note in the place of the old one. A process that is killed here
/// leaves the old note or the new one, and never a part of one.
///
/// If `turn` says that nobody waits for the note any more, the old one stays.
fn write_note(path: &Path, page: &[u8], turn: &Turn) -> io::Result<()> {
    let new_path = write_new(path, page)?;
    if !turn.try_set(Turn::PLACED) {
        return Err(io::ErrorKind::TimedOut.into());
    }
    // Without a swap the old note's space is given up.
    if swap(&new_path, path).is_err() {
        fs::rename(new_path, path)?;
    }
    sync_dir(path)
}

/// Gives each of two files the other's name, in one step, so that both keep
/// their space.
#[cfg(target_os = "linux")]
fn swap(first: &Path, second: &Path) -> io::Result<()> {
    use rustix::fs::{CWD, RenameFlags, renameat_with};
    Ok(renameat_with(
        CWD,
        first,
        CWD,
        second,
        RenameFlags::EXCHANGE,
    )?)
}

#[cfg(not(target_os = "linux"))]
fn swap(_: &Path, _: &Path) -> io::Result<()> {
    Err(io::ErrorKind::Unsupported.into())
}

fn sync_dir(path: &Path) -> io::Result<()> {
    match path.parent() {
        Some(dir) => File::open(dir)?.sync_all(),
        None => Ok(()),
    }
}

/// The whole note file. A file that is missing reads as an empty one.
fn read_note(path: &Path) -> io::Result<Vec<u8>> {
    match open_options(false).open(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(Vec::new()),
        opened => read_page(&opened?),
    }
}

/// An error that says only that the time is over has no number.
fn to_fault(error: &io::Error) -> NoteFault {
    let is_late = error.kind() == io::ErrorKind::TimedOut && error.raw_os_error().is_none();
    NoteFault::Io {
        errno: (!is_late).then(|| error.raw_os_error().unwrap_or(NO_NUMBER)),
    }
}

/// Writes the note beside the old one. No reader looks at that file.
fn write_new(path: &Path, page: &[u8]) -> io::Result<PathBuf> {
    let new_path = path.with_file_name(NEW_NOTE_FILE);
    let new = create_options().open(&new_path)?;
    new.write_all_at(page, 0)?;
    new.sync_all()?;
    Ok(new_path)
}

/// Empties the note and keeps the space of both files. A process that is killed
/// here leaves the old note or no note, and never a part of one. Where the
/// names cannot be swapped, it empties the note in its place, which needs no
/// new file.
fn clear_note(path: &Path) -> io::Result<()> {
    let empty = write_new(path, &[0; NOTE_SIZE]);
    if empty.and_then(|empty| swap(&empty, path)).is_ok() {
        return sync_dir(path);
    }
    let note = open_options(true).open(path)?;
    note.set_len(0)?;
    note.write_all_at(&[0; NOTE_SIZE], 0)?;
    note.sync_all()
}

/// What the note file says about one device in the running boot.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Content {
    Nothing,
    ThisDevice,
    /// A whole note of another boot, owner tag or number.
    Other,
    /// Not a whole note. It can be what is left of one for this device, and a
    /// second stop is worse than a device that a person has to look at.
    Damaged,
}

/// A note counts for this device if the running boot is not known.
fn read_content(page: &[u8], boot: Option<&str>, device: &str) -> Content {
    if page.iter().all(|byte| *byte == 0) {
        return Content::Nothing;
    }
    let words = std::str::from_utf8(page)
        .ok()
        .and_then(|page| page.trim_end_matches('\0').strip_suffix(" end\n"))
        .and_then(|text| text.strip_prefix(FORMAT)?.strip_prefix(' '))
        .and_then(|text| text.split_once(' '));
    // Every field is checked before a note can count for another device:
    // that answer lets a stop go out.
    match words {
        Some((noted_boot, noted_device)) if !noted_boot.is_empty() && is_device(noted_device) => {
            if noted_device == device && boot.is_none_or(|boot| boot == noted_boot) {
                Content::ThisDevice
            } else {
                Content::Other
            }
        }
        _ => Content::Damaged,
    }
}

/// Whether `words` are an owner tag and a device number, as a note writes them.
fn is_device(words: &str) -> bool {
    words.split_once(' ').is_some_and(|(owner_tag, dev_id)| {
        owner_tag
            .parse::<NonZeroU64>()
            .is_ok_and(|tag| tag.to_string() == owner_tag)
            && dev_id
                .parse::<u32>()
                .is_ok_and(|id| id.to_string() == dev_id)
    })
}
