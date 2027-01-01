//! One more sync of the write file, asked before an unclean volume is served
//! again.

use std::fs::File;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

const RETRY_PAUSE: Duration = Duration::from_millis(100);

/// What [`check_witness`] saw. Only [`WitnessVerdict::Ok`] lets the volume be
/// served.
#[derive(Debug)]
pub enum WitnessVerdict {
    /// Every file was synced with no error.
    Ok,
    /// A sync gave an error.
    Failed(io::Error),
    /// No answer: no end within the limit.
    NotKnown,
    /// The check never started, so nothing was asked of the disk, and what
    /// its files have to say is still to be heard. The error says why.
    CouldNotRun(io::Error),
}

/// Runs `fdatasync` on the data file and then on the index file, to hear of
/// data that was lost.
///
/// Give it files that the caller opened itself, not duplicates of the writer's,
/// and opened before any error that they are to hear. The kernel keeps, for each
/// open file, which errors it has been told of. So a duplicate of the writer's
/// file does not hear an error that a sync of the writer returned, and neither
/// does a file opened after that.
///
/// Call it once per unclean end. It syncs duplicates of the given files, which
/// share that record with them, so a second call can answer `Ok` after a first
/// one that did not. Anything but `Ok` means that the volume has failed.
///
/// It blocks, so do not call it on a thread that serves requests. `limit` is one
/// deadline for the whole check: a try to start it is made only when time is
/// left, which the thread can be paused after. A check that could not be started
/// in time is [`WitnessVerdict::CouldNotRun`], with the error of the last try
/// of the step that ran out of time, or with `TimedOut` if that step had no
/// try. Syncs
/// that ended after the deadline are not [`WitnessVerdict::Ok`], however early their
/// answer is read. The error of a sync is [`WitnessVerdict::Failed`] only if it
/// is read before the caller gives up; after that the answer is
/// [`WitnessVerdict::NotKnown`]. The thread of the syncs looks at the time
/// before each sync and can be paused between that look and the sync, so a sync
/// can begin after the deadline, also after this has returned, and use up an
/// error of its file. It logs nothing,
/// as a log call can block past any limit. The system calls of the setup have no
/// limit of their own. In a process that has started or resumed a device, a
/// panic of the thread of the syncs ends the process and gives no answer.
///
/// The syncs run on a thread of their own. One that has no end keeps that thread
/// and the duplicated files for as long as the process lives.
pub fn check_witness(data: &File, index: Option<&File>, limit: Duration) -> WitnessVerdict {
    let verdict = check_with(data, index, limit, File::sync_data);
    crate::queue_end::wait_if_ending();
    verdict
}

pub(crate) fn check_with(
    data: &File,
    index: Option<&File>,
    limit: Duration,
    sync: impl FnMut(&File) -> io::Result<()> + Send + 'static,
) -> WitnessVerdict {
    let start = Instant::now();
    let elapsed = move || start.elapsed();
    check_after(data, index, limit, elapsed, spawn_sync_thread, || {}, sync)
}

/// What the thread of the syncs runs.
type Work = Box<dyn FnOnce() + Send>;

fn spawn_sync_thread(work: Work) -> io::Result<()> {
    thread::Builder::new()
        .name("witness-sync".into())
        .spawn(work)
        .map(drop)
}

/// [`check_with`], with the time since its start from `elapsed` and the start
/// of its thread from `spawn`. The caller runs
/// `given` once the thread has its work, before it waits for the answer.
fn check_after(
    data: &File,
    index: Option<&File>,
    limit: Duration,
    elapsed: impl Fn() -> Duration + Clone + Send + 'static,
    mut spawn: impl FnMut(Work) -> io::Result<()>,
    given: impl FnOnce(),
    sync: impl FnMut(&File) -> io::Result<()> + Send + 'static,
) -> WitnessVerdict {
    let left = {
        let elapsed = elapsed.clone();
        move || limit.saturating_sub(elapsed())
    };
    // A check that could not be started says nothing of the writes, so a lack
    // of files or threads is waited out.
    let files = retried(&left, thread::sleep, || {
        [Some(data), index]
            .into_iter()
            .flatten()
            .map(File::try_clone)
            .collect::<io::Result<Vec<File>>>()
    });
    let files = match files {
        Ok(files) => files,
        Err(error) => return WitnessVerdict::CouldNotRun(error),
    };
    // Set before the first sync, so that an end with no answer before it
    // says that nothing was asked of the disk.
    let began = Arc::new(AtomicBool::new(false));
    let thread = retried(&left, thread::sleep, || {
        // The work is given after the start: a failed start takes nothing.
        let (give, take) = mpsc::sync_channel::<(Vec<File>, _)>(1);
        let (answer, answered) = mpsc::channel();
        let begins = Arc::clone(&began);
        let (left, elapsed) = (left.clone(), elapsed.clone());
        spawn(Box::new(move || {
            if let Ok((files, sync)) = take.recv() {
                let synced = sync_in_turn(&files, left, &begins, sync);
                // No one listens after the limit.
                drop(answer.send((synced, elapsed())));
            }
        }))?;
        Ok((give, answered))
    });
    let (give, answered) = match thread {
        Ok(thread) => thread,
        Err(error) => return WitnessVerdict::CouldNotRun(error),
    };
    // A thread that is gone gives no answer below.
    drop(give.send((files, sync)));
    given();
    match answered.recv_timeout(left()) {
        // When the syncs ended counts, not when this thread got to read it.
        Ok((Ok(()), took)) if took < limit => WitnessVerdict::Ok,
        Ok((Ok(()), _)) | Err(mpsc::RecvTimeoutError::Timeout) => WitnessVerdict::NotKnown,
        Ok((Err(error), _)) => WitnessVerdict::Failed(error),
        Err(mpsc::RecvTimeoutError::Disconnected) if !began.load(Ordering::SeqCst) => {
            if left().is_zero() {
                WitnessVerdict::NotKnown
            } else {
                WitnessVerdict::CouldNotRun(io::Error::other(
                    "the thread ended before the first sync",
                ))
            }
        }
        // It started and may have heard of a loss that no one can ask for now.
        Err(mpsc::RecvTimeoutError::Disconnected) => {
            WitnessVerdict::Failed(io::Error::other("the sync ended with no answer"))
        }
    }
}

/// Syncs `files` in turn until one fails or no time is `left`, and sets
/// `began` ahead of a sync. A file left out makes the end late, so whoever
/// judges the answer by when it came does not take it for `Ok`.
fn sync_in_turn(
    files: &[File],
    left: impl Fn() -> Duration,
    began: &AtomicBool,
    mut sync: impl FnMut(&File) -> io::Result<()>,
) -> io::Result<()> {
    for file in files {
        // A sync uses up the errors of its file, and after the deadline nobody
        // may hear them.
        if left().is_zero() {
            break;
        }
        began.store(true, Ordering::SeqCst);
        sync(file)?;
    }
    Ok(())
}

/// Tries `step` until it works or the time is up, with a `pause` after each try
/// that failed. No try starts after the time is up. The
/// error is that of the last try.
fn retried<T>(
    left: impl Fn() -> Duration,
    mut pause: impl FnMut(Duration),
    mut step: impl FnMut() -> io::Result<T>,
) -> io::Result<T> {
    let mut last = io::Error::from(io::ErrorKind::TimedOut);
    while !left().is_zero() {
        match step() {
            Ok(done) => return Ok(done),
            Err(error) => last = error,
        }
        pause(left().min(RETRY_PAUSE));
    }
    Err(last)
}

#[cfg(test)]
mod tests;
