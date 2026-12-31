//! The first failure of the queues of a device, told at once, and what a worker
//! reports with. Not from upstream.

use std::error::Error;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;
use std::time::Duration;

use tokio::sync::{oneshot, watch};

use crate::ServerLock;
use crate::{
    DeviceTarget, QueueEnd, QueueRing, QueueWorkError, SlotTaskError, UVMUblkQueue, UVMUblkTarget,
    slot,
};

/// The first failure of the queues of a device: see
/// [`UVMUblkDev::failures`](crate::UVMUblkDev::failures).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServeFailure {
    pub qid: u16,
    /// The slot, or `None` for the queue as a whole.
    pub tag: Option<u16>,
    pub kind: ServeFailureKind,
    /// The error with its sources, for a log.
    pub cause: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServeFailureKind {
    /// The worker of the queue was not spawned.
    Spawn,
    /// The queue or the buffer of a slot was not made.
    Setup,
    /// A fetch or a commit of a slot failed.
    Slot,
    /// The target, a slot job or the worker panicked. After a panic of the
    /// target the queue goes on and answers each request with `EIO`.
    Panic,
    /// The worker ended without a result.
    WorkerLost,
    /// The queue ended with no failure while `start` or `resume` still waited.
    /// Only their error names it:
    /// [`UVMUblkDev::failures`](crate::UVMUblkDev::failures) does not.
    Ended,
    /// The queue did not end within its limit: not known.
    EndNotKnown,
}

pub(crate) type FailureSender = watch::Sender<Option<ServeFailure>>;

/// Keeps `failure` if it is the first one, and only logs a later one. `lock`
/// is that of the target: other processes are told before this one.
pub(crate) fn publish(
    failures: &FailureSender,
    lock: Option<&'static ServerLock>,
    failure: ServeFailure,
) {
    // Each record before its log: a subscriber can block.
    let untold = lock.and_then(ServerLock::tell_other_processes);
    failures.send_if_modified(|first| {
        let is_first = first.is_none();
        if is_first {
            *first = Some(failure.clone());
        }
        is_first
    });
    ServerLock::log_untold(untold);
    tracing::error!(?failure, "ublk queue failed");
}

/// The error and each of its sources.
pub(crate) fn chain(error: &dyn Error) -> String {
    let mut text = error.to_string();
    let mut source = error.source();
    while let Some(error) = source {
        text = format!("{text}: {error}");
        source = error.source();
    }
    text
}

/// What the report of a queue shares with the call that spawns its worker.
#[derive(Default)]
struct SpawnState {
    returned: bool,
    /// The report was dropped before the call returned. A call that fails
    /// drops it too, and that is a failure of the spawn, not a lost worker.
    lost: Option<ServeFailure>,
}

/// The side of the spawn call of a [`QueueReport`].
pub(crate) struct SpawnCall {
    failures: FailureSender,
    lock: Option<&'static ServerLock>,
    state: Arc<Mutex<SpawnState>>,
}

impl SpawnCall {
    /// The spawn succeeded: a report that was dropped meanwhile is a lost
    /// worker.
    pub(crate) fn succeeded(self) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.returned = true;
        if let Some(failure) = state.lost.take() {
            publish(&self.failures, self.lock, failure);
        }
    }
}

/// What the worker of one queue tells its device with. A worker that drops it
/// without [`end`](Self::end) is a failure of its queue.
pub struct QueueReport {
    qid: u16,
    failures: FailureSender,
    done: Option<oneshot::Sender<Result<QueueEnd, QueueWorkError>>>,
    spawn: Arc<Mutex<SpawnState>>,
    /// Set when a limit on the worker ended. The control handle of the device
    /// shares it, and sends no `STOP_DEV`, `DEL_DEV` or `ADD_DEV` from then.
    pub(crate) not_known: Arc<AtomicBool>,
    /// The lock of the target, which a limit on the worker marks too, for the
    /// other handles on it.
    pub(crate) lock: Option<&'static ServerLock>,
    /// When the worker has to be set up. The handle of a device gives the
    /// reports of all its queues the same instant.
    pub(crate) setup_from: tokio::time::Instant,
    pub(crate) setup_limit: Duration,
}

impl QueueReport {
    pub(crate) fn new(
        qid: u16,
        failures: FailureSender,
        done: oneshot::Sender<Result<QueueEnd, QueueWorkError>>,
        setup_limit: Duration,
        lock: Option<&'static ServerLock>,
    ) -> (Self, SpawnCall) {
        let state = Arc::new(Mutex::new(SpawnState::default()));
        let call = SpawnCall {
            failures: failures.clone(),
            lock,
            state: Arc::clone(&state),
        };
        let report = Self {
            qid,
            failures,
            done: Some(done),
            spawn: state,
            not_known: Arc::default(),
            lock,
            setup_from: tokio::time::Instant::now(),
            setup_limit,
        };
        (report, call)
    }

    fn failure(&self, tag: Option<u16>, kind: ServeFailureKind, cause: String) -> ServeFailure {
        ServeFailure {
            qid: self.qid,
            tag,
            kind,
            cause,
        }
    }

    /// [`run_slots`](crate::run_slots), which also tells the failure of a slot
    /// when it happens, not when all slots have ended.
    pub async fn run_slots<R: QueueRing, T: UVMUblkTarget>(
        &self,
        queue: UVMUblkQueue<R>,
        tgt: impl Into<DeviceTarget<T>>,
    ) -> QueueEnd {
        slot::serve_slots(queue, tgt, |tag, kind, cause| {
            publish(
                &self.failures,
                self.lock,
                self.failure(Some(tag), kind, cause),
            );
        })
        .await
    }

    /// How the queue ended. An error is a failure of the queue.
    pub fn end(mut self, result: Result<QueueEnd, QueueWorkError>) {
        if matches!(result, Err(QueueWorkError::EndNotKnown)) {
            // Before the failure is told: who hears it must find the flag.
            self.not_known.store(true, Ordering::SeqCst);
            if let Some(lock) = self.lock {
                lock.mark_end_not_known();
            }
        }
        if let Err(error) = &result {
            let kind = match error {
                QueueWorkError::Queue(_) => ServeFailureKind::Setup,
                QueueWorkError::NoResult => ServeFailureKind::WorkerLost,
                QueueWorkError::EndNotKnown => ServeFailureKind::EndNotKnown,
            };
            publish(
                &self.failures,
                self.lock,
                self.failure(None, kind, chain(error)),
            );
        }
        if let Some(done) = self.done.take() {
            // The send fails when the handle of the device is gone.
            drop(done.send(result));
        }
    }
}

/// The kind of the failure that a slot job ended with.
pub(crate) fn kind_of(error: &SlotTaskError) -> ServeFailureKind {
    match error {
        SlotTaskError::Buffer { .. } => ServeFailureKind::Setup,
        SlotTaskError::Slot { .. }
        | SlotTaskError::Fetch { .. }
        | SlotTaskError::Commit { .. }
        | SlotTaskError::NoDescriptor { .. } => ServeFailureKind::Slot,
    }
}

impl Drop for QueueReport {
    fn drop(&mut self) {
        if self.done.is_none() {
            return;
        }
        let (kind, cause) = if thread::panicking() {
            (ServeFailureKind::Panic, "the worker of the queue panicked")
        } else {
            (
                ServeFailureKind::WorkerLost,
                "the worker of the queue ended without a result",
            )
        };
        let failure = self.failure(None, kind, cause.to_owned());
        let mut state = self.spawn.lock().unwrap_or_else(PoisonError::into_inner);
        if state.returned {
            publish(&self.failures, self.lock, failure);
        } else {
            state.lost = Some(failure);
        }
    }
}
