// Ported from AgentENV storage/util/src/io_ring/worker.rs L1-4, L61-65, L91-235, L325-330 at
// 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
//! IoRingWorker is a wrapper that doing IO request, async and using io uring under the hood.
//!
//! Each worker will spawn a new thread and create a current_thread tokio runtime.
//! The request is handled using a mpsc channel.

use io_uring::{opcode, squeue, types};
use std::cell::Cell;
use std::fmt;
use std::fs::File;
use std::io;
use std::mem::ManuallyDrop;
use std::os::fd::AsRawFd;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::pin;
use std::sync::Arc;
use std::sync::mpsc::{SyncSender, sync_channel};
use std::thread::JoinHandle;
use std::time::Duration;
use tokio::runtime::Runtime;
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use tokio::task::{JoinSet, LocalSet};
use tokio::time::{Instant, sleep_until};

use crate::io_ring::error::Error;
use crate::io_ring::uring::{AsyncIoRing, AsyncIoRingBuilder, AsyncIoRingSQE, is_cancel};

/// The number of requests of one worker that can be without an end: the ones
/// in its channel and the ones in flight. Cancels are not among them.
const MAX_REQUESTS: usize = 4096;

/// The same for `AsyncCancel` entries. They have places of their own, so a
/// worker whose other places are all taken can still be told to cancel.
const MAX_CANCELS: usize = 64;

/// The number of requests that can wait in the channel of one worker: room
/// for each request that has a place.
const QUEUE_DEPTH: usize = MAX_REQUESTS + MAX_CANCELS;

const WORKER_ENDED: &str = "the io ring worker has ended";

/// The number of requests that a worker queues before it submits them.
const SUBMIT_BATCH: usize = 32;

/// How long a worker waits before it submits again, after a submit left
/// entries in the queue.
const SUBMIT_AGAIN_AFTER: Duration = Duration::from_millis(10);

/// Counts the refused submits in a row, and says which of them to log: the
/// 1st, 2nd, 4th, 8th and so on. So a refusal that lasts writes few lines.
#[derive(Default)]
struct Refusals(Cell<u64>);

impl Refusals {
    /// The number of the refusal in its row, when it is one to log.
    fn note<T>(&self, submitted: &io::Result<T>) -> Option<u64> {
        let in_a_row = match submitted {
            Ok(_) => 0,
            Err(_) => self.0.get().saturating_add(1),
        };
        self.0.set(in_a_row);
        in_a_row.is_power_of_two().then_some(in_a_row)
    }
}

/// The submit of a worker. An entry that it cannot give to the kernel stays
/// queued, since there is no other way to take it back.
fn logged_submit<S: AsyncIoRingSQE>(uring: AsyncIoRing<S>, worker_id: usize) -> Box<dyn Fn()> {
    let refusals = Refusals::default();
    Box::new(move || {
        let submitted = uring.submit_queued();
        let to_log = refusals.note(&submitted);
        if let (Err(err), Some(in_a_row)) = (submitted, to_log) {
            tracing::error!(?err, worker_id, in_a_row, "the submit of a worker failed");
        }
    })
}

/// What `on_completion` gets: exactly one of the three, exactly once.
///
/// While the kernel refuses every submit of the worker, a queued request
/// gets none of them yet: the worker tries again, and does not end. So a
/// caller must have its own time limit on a request. Giving up does not free
/// the memory of the entry: see the safety sections of
/// [send_io](IoRingHandle::send_io) and
/// [send_io_with](IoRingHandle::send_io_with).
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
    /// The worker has 4096 requests that have not ended (for an `AsyncCancel`
    /// entry: 64 such entries), or its channel is full. A later call can
    /// succeed.
    QueueFull,
    /// The offset given to [read_at](IoRingHandle::read_at) or
    /// [write_at](IoRingHandle::write_at) is above `i64::MAX`.
    OffsetTooLarge,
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
    /// The place of the request under the limit of its worker.
    counted: Option<OwnedSemaphorePermit>,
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
            counted: None,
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
        // Before the call: the closure can send the next request.
        drop(self.counted.take());
        call(outcome);
    }
}

impl Drop for Reply {
    fn drop(&mut self) {
        if self.call.is_none() {
            return;
        }
        let outcome = if self.in_flight {
            Outcome::MayBeInFlight
        } else {
            Outcome::NotQueued(io::Error::other(WORKER_ENDED))
        };
        // The drop of the channel drops each request in it. A panic that
        // left this call would unwind that drop, and the panic of a second
        // closure would then end the process.
        if catch_unwind(AssertUnwindSafe(|| self.finish(outcome))).is_err() {
            tracing::error!("a completion closure panicked in the drop of its request");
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
    /// Gives the queued entries to the kernel. A test can give another one.
    submit: Box<dyn Fn()>,
}

/// A handle that used to communicate with IoRingWorker
///
/// It is `Send` and `Sync`: any thread can send through it, and it needs no
/// runtime of the caller. The worker ends when every clone of the handle is
/// dropped and no entry is queued or in flight.
///
/// A drop of the handles cancels nothing. To end a worker with entries that
/// may never complete, send an `AsyncCancel` entry that matches them, then
/// drop the handles. A cancel has places of its own, so a worker at its
/// limit takes it too.
///
/// A write that a caller has given up on is not taken back: it is still
/// made, and can land over a newer write. See
/// [send_io_with](Self::send_io_with).
pub struct IoRingHandle<S: AsyncIoRingSQE = io_uring::squeue::Entry> {
    pub worker_id: usize,
    request_tx: mpsc::Sender<IoRingRequest<S>>,
    /// [MAX_REQUESTS] places, shared by the clones of the handle.
    limit: Arc<Semaphore>,
    /// [MAX_CANCELS] places for `AsyncCancel` entries, shared in the same way.
    cancels: Arc<Semaphore>,
}

impl<S: AsyncIoRingSQE> Clone for IoRingHandle<S> {
    fn clone(&self) -> Self {
        Self {
            worker_id: self.worker_id,
            request_tx: self.request_tx.clone(),
            limit: self.limit.clone(),
            cancels: self.cancels.clone(),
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
///
/// While the kernel refuses every submit of the worker and entries are
/// queued, a join never returns. Do not join without a limit: look at
/// [is_finished](JoinHandle::is_finished), then drop the join handle.
pub type WorkerThread = JoinHandle<Result<(), Error>>;

/// Spawn a new thread, create an IoRingWorker and a current_thread tokio runtime.
///
/// The ring of the worker has 2048 submission entries, 8192 completion
/// entries, no buffer table and no file table. The call blocks until the
/// ring, the runtime and the watcher of the completions are made.
///
/// `Err`: the thread, the ring, the runtime or the watcher was refused; no
/// thread is left. The join handle gives `Ok(())` when the worker ended with
/// no entry in flight, and the error of the completion loop when that loop
/// failed.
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
            limit: Arc::new(Semaphore::new(MAX_REQUESTS)),
            cancels: Arc::new(Semaphore::new(MAX_CANCELS)),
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
        // Above MAX_REQUESTS and MAX_CANCELS together.
        .cqe_entries(8192)
        .build()?;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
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
    let worker = IoRingWorker {
        worker_id,
        request_rx,
        submit: logged_submit(uring.clone(), worker_id),
        uring,
    };
    let local_set = LocalSet::new();
    let ready = move || {
        // The spawner waits for this report, so it has not gone away.
        let _spawner_gone = started.send(());
    };
    let ended = local_set.block_on(&rt, worker.run(ready));
    drop_tasks(&rt, local_set);
    match &ended {
        Ok(()) => tracing::warn!(worker_id, "io ring worker has exited"),
        Err(err) => tracing::error!(?err, worker_id, "io ring worker has exited"),
    }
    ended
}

/// Drops the tasks of a worker inside its runtime. A task that still waits
/// for a completion holds the guard of its request: the drop of the tasks
/// makes the call of each guard, on this thread.
fn drop_tasks(rt: &Runtime, tasks: LocalSet) {
    let _in_runtime = rt.enter();
    drop(tasks);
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
    /// It calls `ready` once the completions of its ring are watched, and
    /// does not call it when that fails. It ends with `Ok(())` when every
    /// handle is dropped and no entry is in flight, and with the error of the
    /// completion loop when that loop failed. It must run inside a
    /// `LocalSet`.
    async fn run(mut self, ready: impl FnOnce()) -> Result<(), Error> {
        tracing::info!(worker_id = self.worker_id, "IoRingWorker main loop started");
        let watched = self.uring.watch_completions().await;
        if watched.is_ok() {
            ready();
        }
        let mut completion = pin!(async { self.uring.reap_completions(watched?).await });
        // The tasks that wait for a completion, one for each entry in flight.
        let mut waits = JoinSet::new();
        let mut open = true;
        let mut batch = Vec::with_capacity(SUBMIT_BATCH);
        // When to submit the entries that the last submit left in the queue.
        let mut submit_again = None;
        let ended = loop {
            if !open && waits.is_empty() {
                break Ok(());
            }
            tokio::select! {
                ended = &mut completion => {
                    // The completion loop returns only with an error. The
                    // return drops the receiver and the tasks, so each
                    // request that waits gets its answer from its guard.
                    break ended;
                }
                taken = self.request_rx.recv_many(&mut batch, SUBMIT_BATCH), if open => {
                    open = taken > 0;
                    for IoRingRequest::Io { entry, tx } in batch.drain(..) {
                        push_request(&self.uring, entry, tx, &mut waits);
                    }
                    // Here and not when the thread sleeps: a task that keeps
                    // yielding keeps it awake.
                    submit_again = self.submit_queued();
                },
                () = sleep_until(submit_again.unwrap_or_else(Instant::now)),
                    if submit_again.is_some() =>
                {
                    submit_again = self.submit_queued();
                }
                Some(joined) = waits.join_next() => {
                    if let Err(err) = joined {
                        let worker_id = self.worker_id;
                        tracing::error!(?err, worker_id, "a completion closure panicked");
                    }
                }
            }
        };
        if ended.is_err() {
            // Each request in the channel is answered here, on this thread,
            // also one whose place was taken before the close and that is
            // sent after it: `recv` waits for it. No sender holds its place
            // over a wait, so this ends.
            self.request_rx.close();
            while let Some(request) = self.request_rx.recv().await {
                // The drop answers "not queued".
                drop(request);
            }
        }
        ended
    }

    /// Submits, and says when to submit again if entries are still queued:
    /// the kernel refused the call or took only a part.
    fn submit_queued(&self) -> Option<Instant> {
        (self.submit)();
        self.uring
            .has_queued()
            .then(|| Instant::now() + SUBMIT_AGAIN_AFTER)
    }
}

impl<S: AsyncIoRingSQE> IoRingHandle<S> {
    /// The places that `entry` takes one of.
    fn places(&self, entry: &S) -> &Arc<Semaphore> {
        if is_cancel(entry) {
            &self.cancels
        } else {
            &self.limit
        }
    }

    /// Sends `entry` to the worker and waits for its result: the result
    /// field of the completion, as the kernel gave it. Nothing is sent
    /// before the first poll. The future waits while the worker has 4096
    /// requests that have not ended. An `AsyncCancel` entry is not one of
    /// them: it waits only while 64 cancels have not ended.
    ///
    /// While the kernel refuses every submit, this future does not resolve.
    /// A caller with a time limit uses
    /// [send_io_with](Self::send_io_with): a drop of this future does not
    /// take the entry back, and it runs at a later submit.
    ///
    /// So a write that was given up is still made, and can land over a newer
    /// write: do not give up a write and send it again.
    ///
    /// An entry that [send](AsyncIoRing::send) refuses is not queued: the
    /// result is [SendIoError::NotQueued] with the error of `send`.
    ///
    /// # Safety
    ///
    /// What [send](AsyncIoRing::send) asks of every range of memory that
    /// `entry` names (the whole range in one allocation, the permissions,
    /// initialized write sources, no other access while the kernel writes and
    /// no write while it reads) holds from this call until this future returns
    /// `Ok` or `Err(SendIoError::NotQueued)`. A cancel, its success included,
    /// does not end it. After `Err(SendIoError::MayBeInFlight)`, and after a
    /// drop of this future that was polled once, it never ends: the memory is
    /// never freed or used again, and of a range that the kernel reads only
    /// reads are left.
    ///
    /// Each file that `entry` names by descriptor must stay open, and the same
    /// file, for the same time: also while a cancel leaves the entry queued.
    /// The kernel reads the number when it takes the entry, so a number that
    /// was closed and used again sends a write into another file, with `Ok`.
    /// Do not change the flags of the file either: `O_APPEND`, set later,
    /// sends a write to the end of the file, with `Ok`.
    pub async unsafe fn send_io(&self, entry: S) -> Result<i32, SendIoError> {
        // The semaphore is never closed, so this cannot fail.
        let Ok(counted) = self.places(&entry).clone().acquire_owned().await else {
            return Err(SendIoError::NotQueued(io::Error::other(WORKER_ENDED)));
        };
        let Ok(permit) = self.request_tx.reserve().await else {
            return Err(SendIoError::NotQueued(io::Error::other(WORKER_ENDED)));
        };
        let (result_tx, result_rx) = oneshot::channel();
        let mut tx = Reply::new((), move |completion| {
            // The receiver is gone when the future of `send_io` was dropped.
            let _receiver_gone = result_tx.send(completion);
        });
        tx.counted = Some(counted);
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
    /// While the kernel refuses every submit, `on_completion` is not called
    /// yet. A caller with a time limit only stops waiting: it does not free
    /// or use the memory, which comes back in the closure.
    ///
    /// A write that a caller stops waiting for is still made later, and can
    /// land over a newer one. Send no new write to that range or file until
    /// the closure of the old one got [Completion::Done] or
    /// [Completion::NotQueued].
    ///
    /// `Err`: nothing was sent, and every part comes back.
    ///
    /// An entry that [send](AsyncIoRing::send) refuses is sent to the worker
    /// but not queued in the ring: the closure gets [Completion::NotQueued]
    /// with the error of `send`.
    ///
    /// `on_completion` must return fast and must not block: every other
    /// completion of the worker waits behind it. It can send the next entry.
    /// It runs on the worker thread, also for a request that is in the
    /// channel when the completion loop of the worker fails: it then gets
    /// [Completion::NotQueued]. A panic of the closure is caught and logged.
    /// One case can run it elsewhere: the worker thread unwinds from a panic
    /// of its own loop while this call is between its place in the channel
    /// and its send. The closure then runs when the last handle is dropped,
    /// on the thread that drops it, with no runtime.
    ///
    /// # Safety
    ///
    /// What [send](AsyncIoRing::send) asks of every range of memory that
    /// `entry` names (the whole range in one allocation, the permissions,
    /// initialized write sources, no other access while the kernel writes and
    /// no write while it reads) holds from this call until the closure gets
    /// [Completion::Done] or [Completion::NotQueued], also while the caller
    /// has stopped waiting and after a cancel. After
    /// [Completion::MayBeInFlight] it never ends. An `Err` of this call asks
    /// nothing.
    ///
    /// Each range lies in memory that `keep` owns and that does not move when
    /// `keep` moves (heap memory, a mapping), or in memory that is never
    /// freed. `K: Send` does not make that ownership exclusive: where the
    /// kernel writes, no other handle to the memory (a clone of an `Arc`, say)
    /// may reach it, and where it reads, none may change it.
    ///
    /// Each file that `entry` names by descriptor must stay open, and the same
    /// file, until the closure gets [Completion::Done] or
    /// [Completion::NotQueued]: also while the caller has stopped waiting and
    /// the entry is queued. So `keep` must hold the owner of the descriptor.
    /// The kernel reads the number when it takes the entry, so a number that
    /// was closed and used again sends a write into another file, with `Done`.
    /// Do not change the flags of the file either: `O_APPEND`, set later,
    /// sends a write to the end of the file, with `Done`.
    ///
    /// For a plain read or write, [read_at](Self::read_at) and
    /// [write_at](Self::write_at) do all of this and are safe.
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
        // The place under the limit comes first, as in `send_io`: so the
        // channel, as long as the two limits together, has room for each
        // request that has one, and no sender waits for room in it.
        let reserved = match self.places(&entry).clone().try_acquire_owned() {
            Ok(counted) => match self.request_tx.try_reserve() {
                Ok(permit) => Ok((permit, counted)),
                Err(TrySendError::Full(())) => Err(NotSentReason::QueueFull),
                Err(TrySendError::Closed(())) => Err(NotSentReason::WorkerEnded),
            },
            Err(_) if self.request_tx.is_closed() => Err(NotSentReason::WorkerEnded),
            Err(_) => Err(NotSentReason::QueueFull),
        };
        let (permit, counted) = match reserved {
            Ok(reserved) => reserved,
            Err(reason) => {
                return Err(NotSent {
                    reason,
                    entry,
                    keep,
                    on_completion,
                });
            }
        };
        let mut tx = Reply::new(keep, on_completion);
        tx.counted = Some(counted);
        permit.send(IoRingRequest::Io { entry, tx });
        Ok(())
    }
}

/// What [read_at](IoRingHandle::read_at) and
/// [write_at](IoRingHandle::write_at) keep until the end of their request.
pub type FileAndBuf = (Arc<File>, Vec<u8>);

impl<S: AsyncIoRingSQE + From<squeue::Entry>> IoRingHandle<S> {
    /// Reads from `file` at `offset` into `buf`, at most `buf.len()` bytes
    /// and at most `u32::MAX`. The result is the number of bytes read, or a
    /// negated errno.
    ///
    /// The worker owns `file` and `buf` until the closure gets them back, so
    /// the caller may drop its own clone of the file at once. Everything else
    /// is as for [send_io_with](Self::send_io_with): after
    /// [Completion::MayBeInFlight] both are leaked.
    ///
    /// The buffer has no alignment that a file opened with `O_DIRECT` can ask
    /// for.
    ///
    /// The worker shares the open file and not a copy of its flags: nobody may
    /// change them after the hand-over.
    ///
    /// An `offset` above `i64::MAX` sends nothing: every part comes back with
    /// [NotSentReason::OffsetTooLarge]. The kernel reads `u64::MAX` as "at the
    /// position of the file".
    pub fn read_at<F>(
        &self,
        file: Arc<File>,
        mut buf: Vec<u8>,
        offset: u64,
        on_completion: F,
    ) -> Result<(), NotSent<S, FileAndBuf, F>>
    where
        F: FnOnce(Completion<FileAndBuf>) + Send + 'static,
    {
        let len = u32::try_from(buf.len()).unwrap_or(u32::MAX);
        let fd = types::Fd(file.as_raw_fd());
        let read = opcode::Read::new(fd, buf.as_mut_ptr(), len).offset(offset);
        let entry = read.build().into();
        let keep = (file, buf);
        if i64::try_from(offset).is_err() {
            let reason = NotSentReason::OffsetTooLarge;
            return Err(NotSent {
                reason,
                entry,
                keep,
                on_completion,
            });
        }
        // SAFETY: the kept value owns the file, and the buffer, whose heap
        // memory does not move with the `Vec`. Nothing else can reach either
        // one of the two through it until the closure gets it.
        unsafe { self.send_io_with(entry, keep, on_completion) }
    }

    /// Writes `buf` to `file` at `offset`, at most `u32::MAX` bytes. The
    /// result is the number of bytes written, which can be less than
    /// `buf.len()`, or a negated errno. Ownership and alignment are as for
    /// [read_at](Self::read_at).
    ///
    /// The bytes go to `offset` also on a file with `O_APPEND`, from its open
    /// or set later: the write has `RWF_NOAPPEND`, which needs Linux 6.9. An
    /// older kernel writes nothing and the result is `-EOPNOTSUPP`, for every
    /// file. On a file with the append-only attribute the result is `-EPERM`.
    ///
    /// A write that a caller stops waiting for is still made later: see
    /// [send_io_with](Self::send_io_with).
    pub fn write_at<F>(
        &self,
        file: Arc<File>,
        buf: Vec<u8>,
        offset: u64,
        on_completion: F,
    ) -> Result<(), NotSent<S, FileAndBuf, F>>
    where
        F: FnOnce(Completion<FileAndBuf>) + Send + 'static,
    {
        let len = u32::try_from(buf.len()).unwrap_or(u32::MAX);
        let fd = types::Fd(file.as_raw_fd());
        let write = opcode::Write::new(fd, buf.as_ptr(), len)
            .offset(offset)
            .rw_flags(libc::RWF_NOAPPEND);
        let entry = write.build().into();
        let keep = (file, buf);
        if i64::try_from(offset).is_err() {
            let reason = NotSentReason::OffsetTooLarge;
            return Err(NotSent {
                reason,
                entry,
                keep,
                on_completion,
            });
        }
        // SAFETY: as in `read_at`.
        unsafe { self.send_io_with(entry, keep, on_completion) }
    }
}

#[cfg(test)]
mod tests;
