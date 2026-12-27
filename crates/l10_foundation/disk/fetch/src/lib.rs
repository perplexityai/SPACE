//! Makes the files of a volume's sealed layers be in its folder before the
//! volume is served. The bytes come from a [`LayerSource`] of the caller.
//! [`fetch_layers`] takes no lock of a volume, so it can run for long while
//! other volumes go on.

#![cfg(target_os = "linux")]

use std::collections::HashMap;
use std::fmt;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use pplx_space_disk_record::{Layer, WriteFile};
use tokio::sync::{Notify, watch};
use uuid::Uuid;

#[cfg(test)]
mod added_tests;
mod mark;
mod work;

/// Where the bytes of a layer come from.
#[async_trait]
pub trait LayerSource: Send + Sync + 'static {
    /// The bytes of the layer's object from `offset`, `length` of them.
    async fn read(
        &self,
        volume: &str,
        layer: &Layer,
        offset: u64,
        length: u64,
    ) -> Result<Box<dyn LayerStream>, SourceError>;
}

/// The bytes of one read, in order.
#[async_trait]
pub trait LayerStream: Send {
    /// The next bytes, or `None` when the source has no more.
    async fn next(&mut self) -> Result<Option<Bytes>, SourceError>;
}

/// Why a source gave no bytes. It holds no text of the source's client.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SourceError {
    /// The source is still working and has no bytes now. The fetch waits and
    /// asks again from the byte it reached. Only [`Limits::total`] ends this.
    #[error("the source is not there now")]
    Unavailable,
    /// The source refused or failed. The fetch ends.
    #[error("the source failed")]
    Failed,
}

/// The limits of one fetch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// The most bytes that may be missing in all. A file that is there with
    /// the right bytes and is written anew is not missing. One of a wrong size
    /// or with other bytes is.
    pub max_missing_bytes: u64,
    /// The room that stays free on the folder's disk after the fetch.
    pub reserve_bytes: u64,
    /// The longest time in which one file gets no new byte and no
    /// [`SourceError::Unavailable`].
    pub progress: Duration,
    /// The longest time of the whole fetch.
    pub total: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_missing_bytes: 2 << 30,
            reserve_bytes: 1 << 30,
            progress: Duration::from_secs(60),
            total: Duration::from_secs(1800),
        }
    }
}

/// A layer's file, which is in the folder now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Fetched {
    pub layer: Uuid,
    pub file: String,
    /// The digest of the record.
    pub digest: Option<String>,
    /// What this call knows of the file's bytes.
    pub checked: Checked,
}

/// How a layer's file was checked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Checked {
    /// This call hashed the bytes, and they have the digest.
    Digest,
    /// The bytes were not read: the file carries the mark of an earlier hash,
    /// and its inode, size and time of change are still those of that hash.
    Marked,
    /// The bytes were not read and have no digest: the host's own unstored
    /// file, of the right size.
    SizeOnly,
}

/// Why the files are not all there.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum FetchError {
    #[error("layer {layer} (file {file:?}): {reason}")]
    Layer {
        layer: Uuid,
        file: String,
        reason: Reason,
    },
    #[error("{missing} bytes are missing, over the limit of {limit}")]
    OverLimit { missing: u64, limit: u64 },
    #[error(
        "{need} bytes of room are needed with the reserve and {promised} \
         bytes promised to running fetches, {free} are free"
    )]
    NoRoom { need: u64, promised: u64, free: u64 },
    #[error("a fetch of this volume with another folder, layers or write file is running")]
    OtherList,
    /// The total limit ran out with no layer in hand: the list is empty.
    #[error("the fetch is past its total limit")]
    TimedOut,
    #[error("the folder cannot be used: {0}")]
    Folder(io::ErrorKind),
    #[error("the fetch stopped before it ended")]
    Stopped,
}

/// Why one layer's file is not there or not right.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reason {
    BadName,
    NameTwice,
    NoDigest,
    NotRegular,
    WrongSize,
    Changed,
    ShortStream,
    LongStream,
    WrongDigest,
    Source,
    NoProgress,
    TimedOut,
    Io(io::ErrorKind),
    Busy,
}

impl fmt::Display for Reason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::BadName => "the file name is not one that a layer may have",
            Self::NameTwice => "another layer has the same file name or ID",
            Self::NoDigest => "the layer has no digest to check a fetched file with",
            Self::NotRegular => "what is there is not a regular file",
            Self::WrongSize => "the file has another size than the layer",
            Self::Changed => "the file changed while it was checked",
            Self::ShortStream => "the source ended before the layer's size",
            Self::LongStream => "the source gave more than the layer's size",
            Self::WrongDigest => "the bytes have another SHA-256 than the record says",
            Self::Source => "the source failed",
            Self::NoProgress => "no new byte within the time limit",
            Self::TimedOut => "the fetch did not end within its time limit",
            Self::Busy => "another fetch is writing the layer's file",
            Self::Io(kind) => return write!(f, "local file error: {kind}"),
        })
    }
}

type Answer = Result<Vec<Fetched>, FetchError>;

/// What the callers of one fetch must agree on.
#[derive(PartialEq)]
struct Asked {
    folder: PathBuf,
    layers: Vec<Layer>,
    write: WriteFile,
}

/// Tells the thread of a fetch to end.
#[derive(Default)]
struct Stop {
    flag: AtomicBool,
    notify: Notify,
}

impl Stop {
    fn stop(&self) {
        self.flag.store(true, Ordering::SeqCst);
        self.notify.notify_one();
    }

    fn stopped(&self) -> bool {
        self.flag.load(Ordering::SeqCst)
    }
}

/// One running fetch.
struct Flight {
    asked: Arc<Asked>,
    stop: Arc<Stop>,
    answer: watch::Receiver<Option<Answer>>,
    /// Changed only under the lock of [`RUNNING`].
    callers: usize,
    thread: Option<JoinHandle<()>>,
}

/// The running fetches by volume. The lock is never held over a wait, a read
/// or a write, so no volume waits for another.
static RUNNING: LazyLock<Mutex<HashMap<String, Flight>>> = LazyLock::new(Mutex::default);

fn running() -> MutexGuard<'static, HashMap<String, Flight>> {
    RUNNING.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Takes the volume's entry away when its thread ends, also by a panic.
struct Ended {
    volume: String,
    stop: Arc<Stop>,
}

impl Drop for Ended {
    fn drop(&mut self) {
        let mut running = running();
        let own = running.get(&self.volume);
        if own.is_some_and(|flight| Arc::ptr_eq(&flight.stop, &self.stop)) {
            running.remove(&self.volume);
        }
    }
}

/// One caller of a fetch. The drop of the last one ends the work.
struct Caller {
    volume: String,
    stop: Arc<Stop>,
}

impl Drop for Caller {
    fn drop(&mut self) {
        let thread = {
            let mut running = running();
            let Some(flight) = running.get_mut(&self.volume) else {
                return;
            };
            if !Arc::ptr_eq(&flight.stop, &self.stop) {
                return;
            }
            flight.callers = flight.callers.saturating_sub(1);
            if flight.callers > 0 {
                return;
            }
            flight.stop.stop();
            flight.thread.take()
        };
        // Outside the lock: the thread takes it to leave.
        if let Some(thread) = thread {
            // A panic there has already ended the call with `Stopped`.
            let _ = thread.join();
        }
    }
}

/// Makes the file of each layer be in `folder`.
///
/// A file that is there and has a digest is hashed, written anew and then
/// carries a mark (an extended attribute) tied to its inode, size and time of
/// change; while the mark holds it is not read again. A layer with no digest is taken only when
/// its file is the host's own: it has a local entry and is not stored. That
/// file is checked by size alone. A file that is not there, or has another size
/// or other bytes and a digest to check new bytes with, is read from `source`
/// into a side file, counted and hashed, synced, renamed and then marked. A file
/// that is not taken is first linked under a name that ends in `.wrong`, and
/// stays as it is when the source fails. Each call removes the
/// side files that ended fetches left in the folder; a locked one is in use
/// and stays. A layer with no local entry gets the name `layer-<layer id>` and
/// the digest of its object facts. `write` is the record's write file: no
/// layer may take one of its names, and no call removes or replaces the files
/// under them. A new file has the mode 0600. The files fetched before a failure
/// stay, and a later call goes on.
///
/// The work runs on a thread with a runtime of its own. A second call for the
/// volume joins it, and the source and limits of the first call hold.
/// Dropping the future of the last caller stops the work and
/// returns when the thread has ended.
///
/// The drop blocks: call it from a blocking thread; a hung disk is not limited
/// here.
///
/// # Errors
///
/// [`FetchError`].
pub async fn fetch_layers(
    volume: &str,
    folder: &Path,
    layers: &[Layer],
    write: &WriteFile,
    source: Arc<dyn LayerSource>,
    limits: Limits,
) -> Result<Vec<Fetched>, FetchError> {
    let asked = Arc::new(Asked {
        folder: folder.to_path_buf(),
        layers: layers.to_vec(),
        write: write.clone(),
    });
    loop {
        // The guard of the map ends with this block, before any wait.
        let joined = {
            let mut running = running();
            match running.get_mut(volume) {
                Some(flight) if flight.stop.stopped() => Err(flight.answer.clone()),
                Some(flight) if *flight.asked != *asked => return Err(FetchError::OtherList),
                Some(flight) => {
                    flight.callers = flight.callers.saturating_add(1);
                    Ok((flight.answer.clone(), flight.stop.clone()))
                }
                None => {
                    let flight = start(volume, asked.clone(), source.clone(), limits)?;
                    let joined = (flight.answer.clone(), flight.stop.clone());
                    running.insert(volume.to_owned(), flight);
                    Ok(joined)
                }
            }
        };
        match joined {
            Ok((mut answer, stop)) => {
                let _caller = Caller {
                    volume: volume.to_owned(),
                    stop,
                };
                let answer = answer.wait_for(Option::is_some).await;
                let answer = answer.ok().and_then(|answer| answer.clone());
                return answer.unwrap_or(Err(FetchError::Stopped));
            }
            // A stopped fetch still has its thread: no second writer starts
            // until it has left.
            Err(mut leaving) => {
                let _ = leaving.wait_for(Option::is_some).await;
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    }
}

/// Starts the thread of a fetch. The caller holds the lock of [`RUNNING`], so
/// the thread cannot leave before its entry is there.
fn start(
    volume: &str,
    asked: Arc<Asked>,
    source: Arc<dyn LayerSource>,
    limits: Limits,
) -> Result<Flight, FetchError> {
    let stop = Arc::new(Stop::default());
    let (done, answer) = watch::channel(None);
    let work = asked.clone();
    let (volume, own) = (volume.to_owned(), stop.clone());
    let thread = thread::Builder::new()
        .name("disk-fetch".to_owned())
        .spawn(move || {
            // Made here: a guard that a failed spawn drops would take the
            // lock that the caller holds.
            let ended = Ended { volume, stop: own };
            let answer = work::run(&ended, &work, source.as_ref(), limits);
            // The entry goes first: a caller that has the answer can ask
            // again and gets a new fetch.
            drop(ended);
            // No one waits when the callers are gone.
            let _ = done.send(Some(answer));
        })
        .map_err(|error| FetchError::Folder(error.kind()))?;
    Ok(Flight {
        asked,
        stop,
        answer,
        callers: 1,
        thread: Some(thread),
    })
}
