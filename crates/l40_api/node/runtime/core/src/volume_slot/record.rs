//! The last node operation of one volume, kept where it survives a restart
//! of the node.
//!
//! Each node command for a volume carries the ID of its operation and the
//! volume's command counter. The counter goes up with each new operation of
//! the volume, and again each time an operation is cleaned up. An operation
//! can have more than one command under one counter value, each of its own
//! kind: a step with its own name and outcome. The node writes the command
//! down before it acts and the outcome after it.
//!
//! A command is a repeat only when its operation ID, its counter and its
//! kind all equal what is written. A repeat is answered from what is
//! written, and nothing new is done for it:
//!
//! - with an outcome, the answer is that outcome;
//! - without one, the first run did not finish, and the node cannot say what
//!   it left.
//!
//! That holds for the command of the operation that began last. The record
//! keeps the outcome of each older one, and it is never an answer: a later
//! command may have undone it, as a detach undoes the attach before it. The
//! older command is refused when it comes again.
//!
//! A command with a counter above the written one is new, also under the
//! written operation ID: the cleanup of an operation is such a command.
//! One command is not: an attach under the operation ID of a written
//! detach. It is refused at every counter. A detach names the attach that
//! it undoes by the operation ID of that attach and by nothing else, so
//! under an ID that was an attach's twice, a cleanup of the first attach
//! would undo the second. The record holds one operation, so it refuses
//! this only for the ID of the operation that it holds: a caller must not
//! send one operation ID for two attaches.
//!
//! The node also keeps the highest counter that it saw for the volume, in a
//! file of its own, and writes it before it answers: for a command that it
//! runs, for one that it refuses, and for a volume that has no operation
//! yet. A command with a counter below it was replaced and is refused.
//!
//! Only the latest operation is kept: the counter refuses every older one,
//! so no older one can be asked again.
//!
//! One command at a time works on a volume. [`RecordFile`] holds a lock on
//! the volume's directory from the time it is opened until it is dropped,
//! so what a command reads, decides, does and writes is one section, and the
//! next command for the volume sees all of it or none.
//!
//! Beside the record the node keeps one fact that no operation replaces:
//! that the volume's disk was once about to connect to a sandbox. It is
//! written before the disk first connects and never taken back. A volume
//! with that fact may hold a sandbox's data, so nothing may make a file
//! system on it again.

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write as _};
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::Value;

#[cfg(test)]
mod tests;

/// The record's name in the volume's directory.
pub const RECORD_FILE: &str = "operation.json";

/// The name of an attach in the record of its operation.
pub const ATTACH_STEP: &str = "attach";
/// The name of a detach in the record of its operation.
pub const DETACH_STEP: &str = "detach";

// The commands of one operation go one way. A command joins its operation
// only when its name is after the names that the record holds. A name that
// is not here is before all that are: such a command can only open an
// operation.
const STEP_ORDER: [&str; 2] = [ATTACH_STEP, DETACH_STEP];

fn place(step: &str) -> Option<usize> {
    STEP_ORDER.iter().position(|name| *name == step)
}

/// The name, in the volume's directory, of the highest command counter that
/// the node saw for the volume. It is not the counter that guards the saved
/// bytes of the volume's disk.
pub const COUNTER_FILE: &str = "command-counter";

/// The name, in the volume's directory, of the fact that the volume's disk
/// was once about to connect to a sandbox. The file is empty: that the name
/// is there is the fact.
pub const ATTACHED_ONCE_FILE: &str = "attached-once";

/// What the node keeps of one volume and writes again. Each is one file in
/// the volume's directory.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum Kept {
    /// The latest operation: its commands and their outcomes.
    Operation,
    /// The highest command counter that the node saw, as a decimal number.
    Counter,
}

impl Kept {
    /// The file's name in the volume's directory.
    pub const fn file_name(self) -> &'static str {
        match self {
            Self::Operation => RECORD_FILE,
            Self::Counter => COUNTER_FILE,
        }
    }

    // A write that a crash cut short leaves this one name. The next write
    // of the file takes it away and starts it again, so a volume never has
    // more than one leftover of each.
    const fn pending_name(self) -> &'static str {
        match self {
            Self::Operation => "operation.json.pending",
            Self::Counter => "command-counter.pending",
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    /// The node never held the volume.
    #[error("the volume's directory is not on this node")]
    NoVolume,
    #[error(transparent)]
    Io(#[from] io::Error),
}

/// Where the record of one volume is kept.
pub trait RecordStore: Send {
    /// The bytes of the last [`write`](Self::write) of `kept`, or `None`
    /// before the first.
    fn read(&self, kept: Kept) -> Result<Option<Vec<u8>>, StoreError>;

    /// Replaces the bytes of `kept`. When it returns `Ok`, the new bytes
    /// survive a crash. A reader sees the old bytes or the new ones, never
    /// a part.
    fn write(&mut self, kept: Kept, bytes: &[u8]) -> Result<(), StoreError>;

    /// Whether [`mark_attached_once`](Self::mark_attached_once) returned
    /// `Ok` before, at any time.
    fn attached_once(&self) -> Result<bool, StoreError>;

    /// Makes [`attached_once`](Self::attached_once) true for good. When it
    /// returns `Ok`, that survives a crash. Nothing here makes it false
    /// again, and no [`write`](Self::write) changes it.
    fn mark_attached_once(&mut self) -> Result<(), StoreError>;

    /// Makes durable what [`read`](Self::read) and
    /// [`attached_once`](Self::attached_once) show now, and writes nothing.
    /// A [`write`](Self::write) or a mark that failed late can leave a
    /// value that a reader sees and a crash takes away. A caller that
    /// answers from a value it did not write calls this first.
    fn sync(&self) -> Result<(), StoreError>;
}

// How long a task sleeps before it asks for a volume's lock again.
const LOCK_RETRY: Duration = Duration::from_millis(10);

/// A [`RecordStore`] that is files in the volume's own directory. It never
/// makes the directory: a node that has none does not hold the volume.
///
/// It is also the volume's lock, and the only way to the file: while one
/// `RecordFile` of a directory lives, no other opens, in this process or in
/// another. Keep it for the whole command and drop it after the answer is
/// written.
#[derive(Debug)]
pub struct RecordFile {
    directory: PathBuf,
    // The open directory. The lock is on it and ends when it closes.
    _lock: File,
}

impl RecordFile {
    /// Opens the volume's directory and takes its lock. Waits, on this
    /// thread, for as long as another `RecordFile` of the directory lives:
    /// in a task use [`lock_async`](Self::lock_async).
    pub fn lock(directory: impl Into<PathBuf>) -> Result<Self, StoreError> {
        let directory = directory.into();
        let lock = open_directory(&directory)?;
        lock.lock()?;
        Ok(Self {
            directory,
            _lock: lock,
        })
    }

    /// As [`lock`](Self::lock), for a task. It asks for the lock again and
    /// again and sleeps in between, so the wait holds no thread: a caller
    /// that goes away while it waits takes no lock and leaves nothing that
    /// waits on. The waiters are in no order; one command at a time works
    /// on a volume, so no waiter is passed over for long.
    pub async fn lock_async(directory: impl Into<PathBuf>) -> Result<Self, StoreError> {
        let directory = directory.into();
        let opened = directory.clone();
        // The open ends by itself, so it can go to a thread for such work.
        let lock = tokio::task::spawn_blocking(move || open_directory(&opened))
            .await
            .map_err(io::Error::other)??;
        loop {
            match lock.try_lock() {
                Ok(()) => {
                    return Ok(Self {
                        directory,
                        _lock: lock,
                    });
                }
                Err(fs::TryLockError::WouldBlock) => tokio::time::sleep(LOCK_RETRY).await,
                Err(fs::TryLockError::Error(error)) => return Err(error.into()),
            }
        }
    }

    fn open_directory(&self) -> Result<File, StoreError> {
        open_directory(&self.directory)
    }
}

fn open_directory(directory: &Path) -> Result<File, StoreError> {
    File::open(directory).map_err(|error| match error.kind() {
        io::ErrorKind::NotFound => StoreError::NoVolume,
        _ => StoreError::Io(error),
    })
}

impl RecordStore for RecordFile {
    fn read(&self, kept: Kept) -> Result<Option<Vec<u8>>, StoreError> {
        match fs::read(self.directory.join(kept.file_name())) {
            Ok(bytes) => Ok(Some(bytes)),
            // Either the volume has no such file yet, or the node has no
            // such volume.
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                self.open_directory().map(|_| None)
            }
            // A record that is there and cannot be read is not "no record":
            // a command must not take its place.
            Err(error) => Err(error.into()),
        }
    }

    fn write(&mut self, kept: Kept, bytes: &[u8]) -> Result<(), StoreError> {
        let directory = self.open_directory()?;
        let pending = self.directory.join(kept.pending_name());
        let mut file = new_file(&pending)?;
        file.write_all(bytes)?;
        synced(&file)?;
        fs::rename(&pending, self.directory.join(kept.file_name()))?;
        // The rename is durable only when the directory is.
        synced(&directory)?;
        Ok(())
    }

    fn attached_once(&self) -> Result<bool, StoreError> {
        // Whatever is under the name counts, also a link: the fact errs
        // towards "may hold data".
        match fs::symlink_metadata(self.directory.join(ATTACHED_ONCE_FILE)) {
            Ok(_) => Ok(true),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                self.open_directory().map(|_| false)
            }
            Err(error) => Err(error.into()),
        }
    }

    fn mark_attached_once(&mut self) -> Result<(), StoreError> {
        let directory = self.open_directory()?;
        // Made as a new file, and left alone when the name is there: no
        // link under the name is followed, and no byte is ever written.
        let made = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(self.directory.join(ATTACHED_ONCE_FILE));
        match made {
            Ok(file) => synced(&file)?,
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error.into()),
        }
        // The new name is durable only when the directory is.
        synced(&directory)?;
        Ok(())
    }

    fn sync(&self) -> Result<(), StoreError> {
        // A file is synced before it gets its name, so the names are what
        // a failed write can have left undone.
        synced(&self.open_directory()?)?;
        Ok(())
    }
}

// The one place that syncs a file or a directory of the record. The test
// build notes each sync that was done, so that a test sees a missing one
// and one of the wrong kind.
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
    static SYNCS: std::cell::RefCell<Vec<bool>> = const { std::cell::RefCell::new(Vec::new()) };
}

// Makes `path` as a new and empty file. What a cut write left under the name
// is taken away first. A link under the name is never followed, so the bytes
// go nowhere but into the volume's directory.
fn new_file(path: &Path) -> io::Result<File> {
    match fs::remove_file(path) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    OpenOptions::new().write(true).create_new(true).open(path)
}

/// One node command for a volume.
#[derive(Clone, Copy, Debug)]
pub struct Command<'a> {
    /// The volume's command counter when this command was made.
    pub counter: u64,
    pub operation_id: &'a str,
    /// The command's kind: which command of the operation this is.
    pub step: &'a str,
    /// What the command asks for. A repeat must ask for the same.
    pub input: &'a Value,
}

/// What the record says about a command.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Begin {
    /// The command is new. The record now holds it, without an outcome.
    New,
    /// The command ran and this is its outcome.
    Finished(Value),
    /// The command started and no outcome was written.
    Unfinished,
}

/// Why a command is refused. The node must do nothing for it.
#[derive(Debug, thiserror::Error)]
pub enum RecordError {
    #[error("the node does not hold the volume")]
    NoVolume,
    #[error("counter {counter} is below {recorded}, the highest that this node saw for the volume")]
    Stale { counter: u64, recorded: u64 },
    #[error(
        "the counter belongs to another operation, the command to other input, or the operation ID to a detach"
    )]
    Reused,
    #[error("the record does not wait for the outcome of this command")]
    NotBegun,
    #[error("the record cannot be read: {0}")]
    Unreadable(String),
    #[error("the record cannot be written")]
    Write(#[source] io::Error),
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum Progress {
    Started,
    Finished(Value),
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Step {
    input: Value,
    progress: Progress,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Stored {
    counter: u64,
    operation_id: String,
    steps: BTreeMap<String, Step>,
}

// The one place that says how a command stands against what is written:
// `highest` is the highest counter that the node saw for the volume, and
// `stored` is the volume's latest operation.
fn decide(
    highest: u64,
    stored: Option<&Stored>,
    command: &Command<'_>,
) -> Result<Begin, RecordError> {
    if command.counter < highest {
        return Err(RecordError::Stale {
            counter: command.counter,
            recorded: highest,
        });
    }
    // The ID of an operation whose detach is written is no attach's again,
    // at any counter: a cleanup of the attach from before names that ID,
    // and would take out the disk of the later attach.
    if command.step == ATTACH_STEP
        && stored.is_some_and(|stored| {
            stored.operation_id == command.operation_id && stored.steps.contains_key(DETACH_STEP)
        })
    {
        return Err(RecordError::Reused);
    }
    // A counter above the operation's is a new command, also under the
    // operation's ID.
    let Some(stored) = stored.filter(|stored| stored.counter == command.counter) else {
        return Ok(Begin::New);
    };
    if stored.operation_id != command.operation_id {
        return Err(RecordError::Reused);
    }
    // The same operation and counter: a repeat only when the kind is the
    // same too, and only of the command of the operation that began last.
    let latest = stored.steps.iter().max_by_key(|(name, _)| place(name));
    let Some((name, latest)) = latest else {
        return Ok(Begin::New);
    };
    match place(command.step).cmp(&place(name)) {
        // A kind that is after the latest is the operation's next command.
        Ordering::Greater => Ok(Begin::New),
        Ordering::Equal if name == command.step && latest.input == *command.input => {
            Ok(match &latest.progress {
                Progress::Started => Begin::Unfinished,
                Progress::Finished(outcome) => Begin::Finished(outcome.clone()),
            })
        }
        // Other input under the name, or a command from before the latest
        // one: what it did may be undone by now.
        Ordering::Equal | Ordering::Less => Err(RecordError::Reused),
    }
}

/// One command of the recorded operation, as a reader gets it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RecordedStep {
    pub input: Value,
    /// `None` when the command has no outcome.
    pub outcome: Option<Value>,
}

/// The recorded operation, as a reader gets it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Recorded {
    pub counter: u64,
    pub operation_id: String,
    /// The commands of the operation by the name of their step.
    pub steps: BTreeMap<String, RecordedStep>,
}

/// The record of one volume.
#[derive(Debug)]
pub struct OperationRecord<S> {
    store: S,
}

impl<S: RecordStore> OperationRecord<S> {
    pub const fn new(store: S) -> Self {
        Self { store }
    }

    /// The operation the record holds, for a node that started again and
    /// must learn what it left. Writes nothing.
    pub fn recorded(&self) -> Result<Option<Recorded>, RecordError> {
        let recorded = self.load()?.map(|stored| Recorded {
            counter: stored.counter,
            operation_id: stored.operation_id,
            steps: stored
                .steps
                .into_iter()
                .map(|(name, step)| {
                    let outcome = match step.progress {
                        Progress::Started => None,
                        Progress::Finished(outcome) => Some(outcome),
                    };
                    let step = RecordedStep {
                        input: step.input,
                        outcome,
                    };
                    (name, step)
                })
                .collect(),
        });
        Ok(recorded)
    }

    /// What [`begin`](Self::begin) would answer for `command`, with nothing
    /// written. For a caller that refuses some new commands and wants no
    /// record of them. An outcome that it answers is durable, and so is
    /// what refuses a command, as with `begin`.
    pub fn check(&self, command: &Command<'_>) -> Result<Begin, RecordError> {
        let stored = self.load()?;
        let begin = decide(self.highest(stored.as_ref())?, stored.as_ref(), command);
        self.durable(begin)
    }

    /// The highest command counter that the node saw for the volume, and 0
    /// before the first.
    pub fn highest_counter(&self) -> Result<u64, RecordError> {
        self.highest(self.load()?.as_ref())
    }

    /// Call before the node answers a command that it refuses without
    /// [`begin`](Self::begin). A counter above the highest that the node
    /// saw is then written and durable; any other writes nothing, and the
    /// highest is durable all the same. The record of the operation stays
    /// as it is.
    pub fn saw(&mut self, counter: u64) -> Result<(), RecordError> {
        let highest = self.highest_counter()?;
        self.raise(highest, counter)
    }

    /// Call before the node acts on `command`. Only on [`Begin::New`] may
    /// the node act; the command and its counter are then written and
    /// durable. Every other answer writes nothing, and so does every error
    /// but [`RecordError::Write`]: a write that fails late can leave the
    /// command written, and the command then answers [`Begin::Unfinished`]
    /// when it comes again. An outcome is durable when [`Begin::Finished`]
    /// answers it, also one whose [`finish`](Self::finish) failed late. So
    /// is what [`RecordError::Stale`] and [`RecordError::Reused`] refuse a
    /// command by: the command is refused also after the node stopped.
    pub fn begin(&mut self, command: &Command<'_>) -> Result<Begin, RecordError> {
        self.open(command, Progress::Started)
    }

    /// As [`begin`](Self::begin), for a new command whose outcome the node
    /// has before it acts. On [`Begin::New`] the command is written with
    /// `outcome` in one write, so the record never holds it without an
    /// outcome, and the same command again gets `outcome`.
    pub(super) fn begin_finished(
        &mut self,
        command: &Command<'_>,
        outcome: &Value,
    ) -> Result<Begin, RecordError> {
        self.open(command, Progress::Finished(outcome.clone()))
    }

    // Writes a new command with `progress`. All else is as `begin` says.
    fn open(&mut self, command: &Command<'_>, progress: Progress) -> Result<Begin, RecordError> {
        let stored = self.load()?;
        let highest = self.highest(stored.as_ref())?;
        let begin = decide(highest, stored.as_ref(), command);
        if matches!(begin, Ok(Begin::New)) {
            // The counter first. When the node stops between the two
            // writes, the operation from before is still the record, and
            // this command is new when it comes again.
            self.raise(highest, command.counter)?;
            // A new step joins the steps of its operation. A new operation
            // replaces the one before.
            let mut stored = stored
                .filter(|stored| stored.counter == command.counter)
                .unwrap_or_else(|| Stored {
                    counter: command.counter,
                    operation_id: command.operation_id.to_owned(),
                    steps: BTreeMap::new(),
                });
            stored.steps.insert(
                command.step.to_owned(),
                Step {
                    input: command.input.clone(),
                    progress,
                },
            );
            self.save(&stored)?;
        }
        self.durable(begin)
    }

    /// Writes the outcome of the command that [`begin`](Self::begin)
    /// answered [`Begin::New`] for. An outcome is written once. A call that
    /// fails late can leave the outcome written; the command then gets it
    /// when it comes again, once it is durable.
    pub fn finish(
        &mut self,
        operation_id: &str,
        step: &str,
        outcome: &Value,
    ) -> Result<(), RecordError> {
        let mut stored = self
            .load()?
            .filter(|stored| stored.operation_id == operation_id)
            .ok_or(RecordError::NotBegun)?;
        match stored.steps.get_mut(step) {
            Some(step) if matches!(step.progress, Progress::Started) => {
                step.progress = Progress::Finished(outcome.clone());
            }
            _ => return Err(RecordError::NotBegun),
        }
        self.save(&stored)
    }

    /// Whether the volume's disk was once about to connect to a sandbox on
    /// this node. A volume for which this is true may hold a sandbox's data.
    pub fn attached_once(&self) -> Result<bool, RecordError> {
        self.store.attached_once().map_err(read_error)
    }

    /// Call before the volume's disk connects to a sandbox. Only on `Ok`
    /// may it connect; the fact is then durable. It is written once: a call
    /// for a volume that has it writes nothing.
    pub fn mark_attached_once(&mut self) -> Result<(), RecordError> {
        if self.attached_once()? {
            // The mark that made it can have failed after the fact was to
            // be seen.
            return self.store.sync().map_err(write_error);
        }
        self.store.mark_attached_once().map_err(write_error)
    }

    // What an answer is read from is durable before it is the answer: an
    // outcome, and the counter or the operation that refuses a command. The
    // write that made it can have failed after it was to be seen. Without
    // the sync a node that stops can lose it, and a command that was
    // refused is then new when it comes again.
    fn durable(&self, begin: Result<Begin, RecordError>) -> Result<Begin, RecordError> {
        if matches!(
            begin,
            Ok(Begin::Finished(_)) | Err(RecordError::Stale { .. } | RecordError::Reused)
        ) {
            self.store.sync().map_err(write_error)?;
        }
        begin
    }

    fn load(&self) -> Result<Option<Stored>, RecordError> {
        let Some(bytes) = self.store.read(Kept::Operation).map_err(read_error)? else {
            return Ok(None);
        };
        serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|error| RecordError::Unreadable(error.to_string()))
    }

    fn save(&mut self, stored: &Stored) -> Result<(), RecordError> {
        let bytes = serde_json::to_vec(stored).map_err(|error| RecordError::Write(error.into()))?;
        self.store
            .write(Kept::Operation, &bytes)
            .map_err(write_error)
    }

    // The highest counter that the node saw. The counter of the written
    // operation was seen too, also when the counter's own file is not there.
    fn highest(&self, stored: Option<&Stored>) -> Result<u64, RecordError> {
        let written: u64 = match self.store.read(Kept::Counter).map_err(read_error)? {
            None => 0,
            Some(bytes) => std::str::from_utf8(&bytes)
                .ok()
                .and_then(|text| text.trim_end().parse().ok())
                .ok_or_else(|| {
                    RecordError::Unreadable("the command counter is not a number".to_owned())
                })?,
        };
        Ok(written.max(stored.map_or(0, |stored| stored.counter)))
    }

    // Writes `counter` as the highest that the node saw, when it is above
    // `highest`. When it is not, nothing is written, and `highest` is made
    // durable: the write that made it the highest can have failed after the
    // value was to be seen, and the caller answers from it.
    fn raise(&mut self, highest: u64, counter: u64) -> Result<(), RecordError> {
        if counter <= highest {
            return self.store.sync().map_err(write_error);
        }
        self.store
            .write(Kept::Counter, format!("{counter}\n").as_bytes())
            .map_err(write_error)
    }
}

fn write_error(error: StoreError) -> RecordError {
    match error {
        StoreError::NoVolume => RecordError::NoVolume,
        StoreError::Io(error) => RecordError::Write(error),
    }
}

fn read_error(error: StoreError) -> RecordError {
    match error {
        StoreError::NoVolume => RecordError::NoVolume,
        StoreError::Io(error) => RecordError::Unreadable(error.to_string()),
    }
}
