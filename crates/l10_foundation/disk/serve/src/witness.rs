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
    /// its files have to say is still to be heard.
    CouldNotRun,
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
/// It blocks, for at most `limit` in all, so do not call it on a thread that
/// serves requests. The syncs run on a thread of their own. One that has no end
/// keeps that thread and the duplicated files for as long as the process lives.
pub fn check_witness(data: &File, index: Option<&File>, limit: Duration) -> WitnessVerdict {
    check_with(data, index, limit, File::sync_data)
}

fn check_with(
    data: &File,
    index: Option<&File>,
    limit: Duration,
    sync: impl FnMut(&File) -> io::Result<()> + Send + 'static,
) -> WitnessVerdict {
    check_after(data, index, limit, || {}, sync)
}

/// [`check_with`], with a step that its thread runs before the first sync.
fn check_after(
    data: &File,
    index: Option<&File>,
    limit: Duration,
    before: impl FnOnce() + Send + 'static,
    sync: impl FnMut(&File) -> io::Result<()> + Send + 'static,
) -> WitnessVerdict {
    let start = Instant::now();
    let left = || limit.saturating_sub(start.elapsed());
    // A check that could not be started says nothing of the writes, so a lack
    // of files or threads is waited out.
    let files = retried(left, || {
        [Some(data), index]
            .into_iter()
            .flatten()
            .map(File::try_clone)
            .collect::<io::Result<Vec<File>>>()
    });
    let Some(files) = files else {
        return WitnessVerdict::CouldNotRun;
    };
    // Set before the first sync, so that an end with no answer before it
    // says that nothing was asked of the disk.
    let began = Arc::new(AtomicBool::new(false));
    let mut before: Option<Box<dyn FnOnce() + Send>> = Some(Box::new(before));
    let thread = retried(left, || {
        // The work is given after the start: a failed start takes nothing.
        let (give, take) =
            mpsc::sync_channel::<(Vec<File>, _, Option<Box<dyn FnOnce() + Send>>)>(1);
        let (answer, answered) = mpsc::channel();
        let begins = Arc::clone(&began);
        thread::Builder::new()
            .name("witness-sync".into())
            .spawn(move || {
                if let Ok((files, mut sync, before)) = take.recv() {
                    if let Some(before) = before {
                        before();
                    }
                    begins.store(true, Ordering::SeqCst);
                    let synced = files.iter().try_for_each::<_, io::Result<()>>(&mut sync);
                    // No one listens after the limit.
                    drop(answer.send(synced));
                }
            })?;
        Ok((give, answered))
    });
    let Some((give, answered)) = thread else {
        return WitnessVerdict::CouldNotRun;
    };
    // A thread that is gone gives no answer below.
    drop(give.send((files, sync, before.take())));
    match answered.recv_timeout(left()) {
        Ok(Ok(())) => WitnessVerdict::Ok,
        Ok(Err(error)) => WitnessVerdict::Failed(error),
        Err(mpsc::RecvTimeoutError::Timeout) => WitnessVerdict::NotKnown,
        Err(mpsc::RecvTimeoutError::Disconnected) if !began.load(Ordering::SeqCst) => {
            WitnessVerdict::CouldNotRun
        }
        // It started and may have heard of a loss that no one can ask for now.
        Err(mpsc::RecvTimeoutError::Disconnected) => {
            WitnessVerdict::Failed(io::Error::other("the sync ended with no answer"))
        }
    }
}

/// Tries `step` until it works or nothing is left of the time.
fn retried<T>(left: impl Fn() -> Duration, mut step: impl FnMut() -> io::Result<T>) -> Option<T> {
    let mut said = false;
    loop {
        match step() {
            Ok(done) => return Some(done),
            Err(error) if !said => {
                tracing::error!(%error, "a flush through a witness could not start, tried again");
                said = true;
            }
            Err(_) => {}
        }
        if left().is_zero() {
            return None;
        }
        thread::sleep(left().min(RETRY_PAUSE));
    }
}

#[cfg(test)]
mod tests;
