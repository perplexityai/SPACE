// Ported from AgentENV storage/util/src/io_ring/worker.rs L1-4, L61-65, L91-235, L325-330 at
// 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
//! IoRingWorker is a wrapper that doing IO request, async and using io uring under the hood.
//!
//! Each worker will spawn a new thread and create a current_thread tokio runtime.
//! The request is handled using a mpsc channel.

use std::cell::RefCell;
use std::fmt;
use std::io;
use std::mem::ManuallyDrop;
use std::pin::pin;
use std::sync::mpsc::{SyncSender, sync_channel};
use std::thread::JoinHandle;
use tokio::runtime::Runtime;
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{mpsc, oneshot};
use tokio::task::{JoinSet, LocalSet};

use crate::io_ring::error::Error;
use crate::io_ring::uring::{AsyncIoRing, AsyncIoRingBuilder, AsyncIoRingSQE};

/// The number of requests that can wait in the channel of one worker.
const QUEUE_DEPTH: usize = 4096;

const WORKER_ENDED: &str = "the io ring worker has ended";

thread_local! {
    /// The submit of the ring of this worker thread, for the park hook of its
    /// runtime: the hook must be `Send`, and the ring is not.
    static SUBMIT: RefCell<Option<Box<dyn Fn()>>> = const { RefCell::new(None) };
}

/// The park hook of the worker's runtime: the thread is about to sleep, so
/// the queued entries go to the kernel now.
fn submit_on_park() {
    let _no_thread_local = SUBMIT.try_with(|submit| {
        let Ok(submit) = submit.try_borrow() else {
            return;
        };
        let Some(submit) = submit.as_ref() else {
            return;
        };
        submit();
    });
}

/// What `on_completion` gets: exactly one of the three, exactly once.
#[derive(Debug)]
pub enum Completion<K> {
    /// The kernel answered. `result` is the result field of the completion:
    /// a negative value is a negated errno. `keep` is the caller's again.
    Done { result: i32, keep: K },
    /// The entry was never given to the kernel. `keep` is the caller's again.
    NotQueued { error: io::Error, keep: K },
    /// The worker ended with the entry in flight. The kernel may still read
    /// or write the memory that the entry names. The worker did not drop
    /// `keep`: it is leaked.
    MayBeInFlight,
}

/// The error of [send_io](IoRingHandle::send_io). Two cases.
#[derive(Debug, thiserror::Error)]
pub enum SendIoError {
    /// The entry was never given to the kernel. The memory that it names
    /// is free to use.
    #[error("the entry was not queued")]
    NotQueued(#[source] io::Error),
    /// The worker ended before the completion. The kernel may still read or
    /// write the memory that the entry names: it must never be freed.
    #[error("the worker ended; the entry may be in flight")]
    MayBeInFlight,
}

/// [send_io_with](IoRingHandle::send_io_with) sent nothing. Every part that
/// the caller gave comes back.
pub struct NotSent<S, K, F> {
    pub reason: NotSentReason,
    pub entry: S,
    pub keep: K,
    pub on_completion: F,
}

impl<S, K, F> fmt::Debug for NotSent<S, K, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NotSent")
            .field("reason", &self.reason)
            .finish_non_exhaustive()
    }
}

/// Why [send_io_with](IoRingHandle::send_io_with) sent nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotSentReason {
    /// The worker thread has ended.
    WorkerEnded,
    /// As many requests as the channel holds wait for the worker. A later
    /// call can succeed.
    QueueFull,
}

/// How a request ended, before `keep` is put with it.
enum Outcome {
    Done(i32),
    NotQueued(io::Error),
    MayBeInFlight,
}

/// The closure of one request, and the rule that it is called exactly once.
///
/// The guard is made with the request. `done` and `not_queued` make the
/// call. When neither did, `Drop` makes it: with "not queued" for a request
/// whose entry was never pushed, and with "may be in flight" for one whose
/// entry was. So the caller learns the end of a request in every path, but
/// for the end of the process.
struct Reply {
    call: Option<Box<dyn FnOnce(Outcome) + Send>>,
    /// The entry is in the submission queue of the ring, or the kernel has it.
    in_flight: bool,
}

impl Reply {
    fn new<K, F>(keep: K, on_completion: F) -> Self
    where
        K: Send + 'static,
        F: FnOnce(Completion<K>) + Send + 'static,
    {
        let call = move |outcome: Outcome| {
            let completion = match outcome {
                Outcome::Done(result) => Completion::Done { result, keep },
                Outcome::NotQueued(error) => Completion::NotQueued { error, keep },
                Outcome::MayBeInFlight => {
                    // The kernel may still read or write the memory that
                    // `keep` owns, so `keep` is never dropped.
                    let _leaked = ManuallyDrop::new(keep);
                    Completion::MayBeInFlight
                }
            };
            on_completion(completion);
        };
        Self {
            call: Some(Box::new(call)),
            in_flight: false,
        }
    }

    /// The entry of the request is in the submission queue from now on.
    fn pushed(&mut self) {
        self.in_flight = true;
    }

    /// The completion of the entry came.
    fn done(mut self, result: i32) {
        self.finish(Outcome::Done(result));
    }

    /// The entry was not put in the submission queue.
    fn not_queued(mut self, error: io::Error) {
        self.finish(Outcome::NotQueued(error));
    }

    fn finish(&mut self, outcome: Outcome) {
        let Some(call) = self.call.take() else {
            return;
        };
        call(outcome);
    }
}

impl Drop for Reply {
    fn drop(&mut self) {
        if self.call.is_none() {
            return;
        }
        if self.in_flight {
            self.finish(Outcome::MayBeInFlight);
        } else {
            self.finish(Outcome::NotQueued(io::Error::other(WORKER_ENDED)));
        }
    }
}

enum IoRingRequest<S: AsyncIoRingSQE> {
    Io { entry: S, tx: Reply },
}

/// A wrapper over io uring worker, running on a single thread tokio runtime
struct IoRingWorker<S: AsyncIoRingSQE> {
    /// Worker ID
    worker_id: usize,
    /// Request receiver
    request_rx: mpsc::Receiver<IoRingRequest<S>>,
    uring: AsyncIoRing<S>,
}

/// A handle that used to communicate with IoRingWorker
///
/// It is `Send` and `Sync`: any thread can send through it, and it needs no
/// runtime of the caller. The worker ends when every clone of the handle is
/// dropped and no entry is in flight.
pub struct IoRingHandle<S: AsyncIoRingSQE = io_uring::squeue::Entry> {
    pub worker_id: usize,
    request_tx: mpsc::Sender<IoRingRequest<S>>,
}

impl<S: AsyncIoRingSQE> Clone for IoRingHandle<S> {
    fn clone(&self) -> Self {
        Self {
            worker_id: self.worker_id,
            request_tx: self.request_tx.clone(),
        }
    }
}

impl<S: AsyncIoRingSQE> fmt::Debug for IoRingHandle<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IoRingHandle")
            .field("worker_id", &self.worker_id)
            .finish_non_exhaustive()
    }
}

/// The thread of a worker. Its join gives `Ok(())` when the worker ended with
/// no entry in flight, and the error of the completion loop when that loop
/// failed.
pub type WorkerThread = JoinHandle<Result<(), Error>>;

/// Spawn a new thread, create an IoRingWorker and a current_thread tokio runtime.
///
/// The ring of the worker has 2048 submission entries, 4096 completion
/// entries, no buffer table and no file table. The call blocks until the
/// ring and the runtime are made.
///
/// `Err`: the thread, the ring or the runtime was refused; no thread is
/// left. The join handle gives `Ok(())` when the worker ended with no entry
/// in flight, and the error of the completion loop when that loop failed.
pub fn spawn_io_ring_worker<S: AsyncIoRingSQE>(
    worker_id: usize,
) -> Result<(IoRingHandle<S>, WorkerThread), Error> {
    let (request_tx, request_rx) = mpsc::channel(QUEUE_DEPTH);
    let (started_tx, started_rx) = sync_channel(1);
    let thread = std::thread::Builder::new()
        .name(format!("io-ring-{worker_id}"))
        .spawn(move || worker_thread(worker_id, request_rx, started_tx))
        .map_err(Error::kernel("spawn io ring worker thread"))?;
    if started_rx.recv().is_ok() {
        let handle = IoRingHandle {
            worker_id,
            request_tx,
        };
        return Ok((handle, thread));
    }
    // The thread ended before it reported its start: its result says why.
    match thread.join() {
        Ok(Err(err)) => Err(err),
        Ok(Ok(())) | Err(_) => Err(Error::WorkerEnded(WORKER_ENDED)),
    }
}

/// Makes the ring of a worker and the runtime that drives it.
fn start<S: AsyncIoRingSQE>() -> Result<(AsyncIoRing<S>, Runtime), Error> {
    // FIXME: different args for different S (128 cal use smaller value)
    let ring = AsyncIoRingBuilder::<S>::new()
        .sqe_entries(2048)
        .cqe_entries(4096)
        .build()?;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .on_thread_park(submit_on_park)
        .build()
        .map_err(Error::kernel("build tokio runtime for io ring worker"))?;
    Ok((ring, rt))
}

/// The body of the worker thread.
fn worker_thread<S: AsyncIoRingSQE>(
    worker_id: usize,
    request_rx: mpsc::Receiver<IoRingRequest<S>>,
    started: SyncSender<()>,
) -> Result<(), Error> {
    // TODO: set thread affinity
    let (uring, rt) = match start::<S>() {
        Ok(parts) => parts,
        Err(err) => {
            tracing::error!(?err, worker_id, "create io ring worker failed");
            return Err(err);
        }
    };
    let submit = {
        let uring = uring.clone();
        move || {
            // if submit via uring failed, the entries stay queued, since
            // there is no easy fallback, currently.
            if let Err(err) = uring.submit_queued() {
                tracing::error!(?err, worker_id, "on_thread_park callback failed");
            }
        }
    };
    SUBMIT.set(Some(Box::new(submit)));
    let worker = IoRingWorker {
        worker_id,
        request_rx,
        uring,
    };
    // The spawner waits for this report, so it has not gone away.
    let _spawner_gone = started.send(());
    let local_set = LocalSet::new();
    let ended = local_set.block_on(&rt, worker.run());
    {
        // A task that still waits for a completion holds the guard of its
        // request. The drop of the tasks makes the call of each guard, on
        // this thread and inside the runtime.
        let _in_runtime = rt.enter();
        drop(local_set);
    }
    drop(SUBMIT.take());
    match &ended {
        Ok(()) => tracing::warn!(worker_id, "io ring worker has exited"),
        Err(err) => tracing::error!(?err, worker_id, "io ring worker has exited"),
    }
    ended
}

/// Puts the entry of one request in the submission queue, and spawns the
/// local task that waits for its completion and calls the closure.
///
/// The push is made here and not in the task, so that a request is "not
/// queued" or "in flight" at every moment, and the entries are queued in the
/// order of the requests. A failed push is answered in a task too: a closure
/// that panics unwinds its task and not the loop of the worker.
fn push_request<S: AsyncIoRingSQE>(
    uring: &AsyncIoRing<S>,
    entry: S,
    mut tx: Reply,
    waits: &mut JoinSet<()>,
) {
    // SAFETY: the sender of the request made the promise of `send_io` or of
    // `send_io_with`: every address in `entry` stays valid until the
    // completion of the entry, and after an end without a completion the
    // guard `tx` does not drop what it keeps.
    let sent = unsafe { uring.send(entry) };
    match sent {
        Ok(fut) => {
            tx.pushed();
            waits.spawn_local(async move { tx.done(fut.await) });
        }
        Err(err) => {
            waits.spawn_local(async move { tx.not_queued(err) });
        }
    }
}

impl<S: AsyncIoRingSQE> IoRingWorker<S> {
    /// Run the worker event loop
    ///
    /// It ends with `Ok(())` when every handle is dropped and no entry is in
    /// flight, and with the error of the completion loop when that loop
    /// failed. It must run inside a `LocalSet`.
    async fn run(mut self) -> Result<(), Error> {
        tracing::info!(worker_id = self.worker_id, "IoRingWorker main loop started");
        let mut completion = pin!(self.uring.handle_completion());
        // The tasks that wait for a completion, one for each entry in flight.
        let mut waits = JoinSet::new();
        let mut open = true;
        loop {
            if !open && waits.is_empty() {
                return Ok(());
            }
            tokio::select! {
                ended = &mut completion => {
                    // The completion loop returns only with an error. The
                    // return drops the receiver and the tasks, so each
                    // request that waits gets its answer from its guard.
                    return ended;
                }
                request = self.request_rx.recv(), if open => match request {
                    Some(IoRingRequest::Io { entry, tx }) => {
                        push_request(&self.uring, entry, tx, &mut waits);
                    }
                    None => open = false,
                },
                Some(joined) = waits.join_next() => {
                    if let Err(err) = joined {
                        let worker_id = self.worker_id;
                        tracing::error!(?err, worker_id, "a completion closure panicked");
                    }
                }
            }
        }
    }
}

impl<S: AsyncIoRingSQE> IoRingHandle<S> {
    /// Sends `entry` to the worker and waits for its result: the result
    /// field of the completion, as the kernel gave it. Nothing is sent
    /// before the first poll. The future waits while the channel is full.
    ///
    /// # Safety
    ///
    /// Every address in `entry` must stay valid, and its memory must not be
    /// moved or freed, until this future returns `Ok` or
    /// `Err(SendIoError::NotQueued)`. After `Err(SendIoError::MayBeInFlight)`,
    /// and after a drop of this future that was polled once, the memory must
    /// never be freed.
    pub async unsafe fn send_io(&self, entry: S) -> Result<i32, SendIoError> {
        let Ok(permit) = self.request_tx.reserve().await else {
            return Err(SendIoError::NotQueued(io::Error::other(WORKER_ENDED)));
        };
        let (result_tx, result_rx) = oneshot::channel();
        let tx = Reply::new((), move |completion| {
            // The receiver is gone when the future of `send_io` was dropped.
            let _receiver_gone = result_tx.send(completion);
        });
        permit.send(IoRingRequest::Io { entry, tx });
        match result_rx.await {
            Ok(Completion::Done { result, keep: () }) => Ok(result),
            Ok(Completion::NotQueued { error, keep: () }) => Err(SendIoError::NotQueued(error)),
            Ok(Completion::MayBeInFlight) | Err(_) => Err(SendIoError::MayBeInFlight),
        }
    }

    /// Sends `entry` to the worker. The worker holds `keep` until the
    /// completion of the entry, and then calls `on_completion` once, on the
    /// worker thread. The caller holds no future and needs no runtime. The
    /// call never blocks.
    ///
    /// `Err`: nothing was sent, and every part comes back.
    ///
    /// `on_completion` must return fast and must not block: every other
    /// completion of the worker waits behind it. It can send the next entry.
    /// One case runs it on another thread: the worker thread has ended, and
    /// the request was still in the channel. Then it gets
    /// [Completion::NotQueued] on the thread that drops the channel, with no
    /// runtime.
    ///
    /// # Safety
    ///
    /// Every address in `entry` must point into memory that `keep` owns and
    /// that does not move when `keep` moves (heap memory, a mapping), or
    /// into memory that is never freed.
    pub unsafe fn send_io_with<K, F>(
        &self,
        entry: S,
        keep: K,
        on_completion: F,
    ) -> Result<(), NotSent<S, K, F>>
    where
        K: Send + 'static,
        F: FnOnce(Completion<K>) + Send + 'static,
    {
        let permit = match self.request_tx.try_reserve() {
            Ok(permit) => permit,
            Err(err) => {
                let reason = match err {
                    TrySendError::Full(()) => NotSentReason::QueueFull,
                    TrySendError::Closed(()) => NotSentReason::WorkerEnded,
                };
                return Err(NotSent {
                    reason,
                    entry,
                    keep,
                    on_completion,
                });
            }
        };
        let tx = Reply::new(keep, on_completion);
        permit.send(IoRingRequest::Io { entry, tx });
        Ok(())
    }
}

#[cfg(test)]
mod tests;
