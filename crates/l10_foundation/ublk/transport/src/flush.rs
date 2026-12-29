// SPDX-License-Identifier: Apache-2.0

//! The flushes of one device. One flush runs at a time. Those that arrive
//! while it runs share one more, which starts after it ended. After one that
//! failed, or after a write that was lost, the device takes no further write
//! or flush.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};

use tokio::sync::watch;

use crate::server_lock::ServerLock;

/// What the queues of one device share about its flushes.
#[derive(Debug, Default)]
pub(crate) struct FlushGate {
    failed: AtomicBool,
    runs: Mutex<Runs>,
    changed: watch::Sender<()>,
}

/// The calls of the target for a flush, counted from 1.
#[derive(Debug, Default)]
struct Runs {
    started: u64,
    ended: u64,
    running: bool,
}

/// What one flush request does.
pub(crate) enum Turn<'a> {
    /// Call the target, then [`Running::end`].
    Run(Running<'a>),
    /// A call that started after this request arrived ended well.
    Done,
    /// A flush of the device failed.
    Failed,
}

/// The one call of the target for a flush that runs. One that is dropped
/// before its end failed: its error, if it had one, reaches no one.
pub(crate) struct Running<'a> {
    gate: &'a FlushGate,
    lock: Option<&'static ServerLock>,
    ended: bool,
}

impl FlushGate {
    /// Whether a flush failed: every later write and flush is refused.
    pub(crate) fn failed(&self) -> bool {
        self.failed.load(Ordering::SeqCst)
    }

    /// A flush failed or a write was lost: first every later write and flush
    /// is refused, then the hook of `lock` starts, if it did not before.
    pub(crate) fn fail(&self, lock: Option<&'static ServerLock>) {
        let armed = lock.and_then(ServerLock::arm_flush_hook);
        self.failed.store(true, Ordering::SeqCst);
        if let Some(armed) = armed {
            armed.start();
        }
    }

    /// Waits until this request has its own call to make, or the answer of
    /// one. It takes only a call that starts after this function was first
    /// polled.
    pub(crate) async fn turn(&self, lock: Option<&'static ServerLock>) -> Turn<'_> {
        let mut changed = self.changed.subscribe();
        let wanted = self.runs().started + 1;
        loop {
            changed.borrow_and_update();
            {
                let mut runs = self.runs();
                if self.failed() {
                    return Turn::Failed;
                }
                if runs.ended >= wanted {
                    return Turn::Done;
                }
                if !runs.running {
                    runs.running = true;
                    runs.started += 1;
                    return Turn::Run(Running {
                        gate: self,
                        lock,
                        ended: false,
                    });
                }
            }
            // The sender is a field of `self`, so there is no error.
            drop(changed.changed().await);
        }
    }

    fn runs(&self) -> MutexGuard<'_, Runs> {
        self.runs.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Running<'_> {
    /// The call ended, well or not; a failure is [`FlushGate::fail`].
    pub(crate) fn end(mut self, well: bool) {
        self.ended = true;
        self.finish(well);
    }

    fn finish(&self, well: bool) {
        if !well {
            self.gate.fail(self.lock);
        }
        {
            let mut runs = self.gate.runs();
            runs.running = false;
            runs.ended = runs.started;
        }
        self.gate.changed.send_replace(());
    }
}

impl Drop for Running<'_> {
    fn drop(&mut self) {
        if !self.ended {
            self.finish(false);
        }
    }
}
