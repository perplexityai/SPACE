// Ported from AgentENV storage/ublk/src/dev.rs L281-282 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/ublk/src/dev.rs L307-315 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/ublk/src/queue.rs L178-178 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
//! The queue workers of a device: one thread for each queue, with its ring,
//! its runtime and the jobs of its slots.

use std::io;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::sync::mpsc::{Receiver, RecvTimeoutError, SyncSender, sync_channel};
use std::thread;
use std::time::Duration;

use pplx_space_ublk_uapi as ublk_sys;
use tokio::runtime::{Builder, Runtime};

use crate::dev::sealed;
use crate::queue::ring::sealed as ring_sealed;
use crate::queue::uring_ring::{Done, Driver, Submit, Watched};
use crate::served::CharDev;
use crate::uring::Ring;
use crate::{
    DeviceTarget, QueueReport, QueueRing, QueueWorkError, QueueWorkers, UVMUblkQueue,
    UVMUblkTarget, linux_cap,
};

/// Serves each queue on a thread of its own, `ublk-q-<device>-<queue>`, on a
/// ring of the kernel. The spawn blocks its caller until the thread is set up,
/// and gives the error of a setup that failed. All the queues of a device
/// together have [`DevLimits::queue_setup`](crate::DevLimits::queue_setup). An
/// async caller of
/// [`start`](crate::UVMUblkDev::start) or
/// [`resume`](crate::UVMUblkDev::resume) runs it on a blocking thread. The
/// thread has no time limit for a request and ends when its slots have ended;
/// nothing joins it.
///
/// A limit that ends means "not known", never "stopped". After the setup
/// limit the spawn is an error of kind `TimedOut`; a thread that is set up
/// later drops what it made and serves nothing. When the work that the target
/// gave to a blocking thread has not ended [`Self::end_limit`] after the
/// slots, the queue ends with
/// [`QueueWorkError::EndNotKnown`](crate::QueueWorkError::EndNotKnown); that
/// work still runs, and only the end of the process stops it. After either,
/// the control handle of the device sends no `STOP_DEV`, `DEL_DEV` or
/// `ADD_DEV`. End the process with a failure.
///
/// The thread drops `CAP_SYS_ADMIN` from its effective set first (see
/// [`linux_cap::drop_effective_capability_for_current_thread`]). A target runs
/// on a current-thread tokio runtime with I/O and timers. A call that holds
/// that thread holds the queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueueThreads {
    /// How long a worker whose slots have ended waits for the work that its
    /// target gave to a blocking thread. No default.
    pub end_limit: Duration,
    /// How long the ring of a queue may refuse a submit with `EAGAIN` or
    /// `EBUSY` before it fails. No default.
    pub submit_limit: Duration,
}

impl sealed::Sealed for QueueThreads {}

impl<T: UVMUblkTarget> QueueWorkers<T> for QueueThreads {
    fn spawn(
        &self,
        qid: u16,
        dev_info: ublk_sys::ublksrv_ctrl_dev_info,
        cdev: Arc<CharDev>,
        tgt: DeviceTarget<T>,
        report: QueueReport,
    ) -> io::Result<()> {
        let entries = (u32::from(dev_info.queue_depth) * 4).max(64);
        let make = move || Ring::new(entries);
        spawn_queue(*self, make, qid, dev_info, cdev, tgt, report)
    }
}

struct ThreadRing<S>(Driver<S>);

impl<S> ring_sealed::Sealed for ThreadRing<S> {}

impl<S: Submit> QueueRing for ThreadRing<S> {
    unsafe fn send_io_cmd(&self, op: u32, cmd: [u8; 16], done: Done) {
        // SAFETY: the contract of this method.
        unsafe { self.0.send(op, cmd, done) }
    }
}

/// What the thread has after its setup. The fields drop in their order: the
/// registration before the runtime that holds it.
struct Parts<S: Submit> {
    queue: UVMUblkQueue<ThreadRing<S>>,
    ring: Watched<S>,
    runtime: Runtime,
    ender: Ender,
}

/// A thread that drops the runtime of a queue, so that the queue thread can
/// stop waiting for it. Made in the setup: the end cannot fail to make it.
struct Ender {
    give: SyncSender<Runtime>,
    dropped: Receiver<()>,
}

impl Ender {
    fn new(name: String) -> io::Result<Self> {
        let (give, take) = sync_channel::<Runtime>(1);
        let (tell, dropped) = sync_channel(1);
        thread::Builder::new().name(name).spawn(move || {
            if let Ok(runtime) = take.recv() {
                drop(runtime);
                // The queue thread no longer waits after its limit.
                tell.send(()).unwrap_or_default();
            }
        })?;
        Ok(Self { give, dropped })
    }

    /// Whether the runtime was dropped within `limit`. The drop waits for the
    /// work on the blocking threads of the runtime.
    fn ends(self, runtime: Runtime, limit: Duration) -> bool {
        self.give.send(runtime).is_ok() && self.dropped.recv_timeout(limit).is_ok()
    }
}

fn set_up<S: Submit>(
    make: impl FnOnce() -> io::Result<S>,
    qid: u16,
    dev_info: ublk_sys::ublksrv_ctrl_dev_info,
    cdev: Arc<CharDev>,
    submit_limit: Duration,
) -> io::Result<Parts<S>> {
    // The kernel scans partitions in START_DEV, under the device mutex, unless
    // a queue fetched its requests without CAP_SYS_ADMIN. If the server dies
    // during that scan, the device can be neither recovered nor deleted.
    // Nothing reads ublk partitions.
    linux_cap::drop_effective_capability_for_current_thread(linux_cap::CAP_SYS_ADMIN)?;
    let ender = Ender::new(format!("ublk-e-{}-{qid}", dev_info.dev_id))?;
    let runtime = Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(64)
        .build()?;
    let driver = Driver::new(make()?, Arc::clone(&cdev) as _, submit_limit);
    let ring = {
        let _inside = runtime.enter();
        driver.watch()?
    };
    // SAFETY: `dev_info` is the kernel's record of the device of `cdev`, which
    // the ring holds. Code outside this crate cannot make the `QueueReport`
    // that a spawn needs, and `UVMUblkDev` passes the record that `ADD_DEV` or
    // `GET_DEV_INFO` returned.
    let queue = unsafe { UVMUblkQueue::new(qid, dev_info, &*cdev, ThreadRing(driver)) }
        .map_err(io::Error::other)?;
    Ok(Parts {
        queue,
        ring,
        runtime,
        ender,
    })
}

/// The order of the end: every slot job, then the ring with its share of the
/// char device, then the runtime, and only then the report. So the thread
/// holds neither the char device nor the target when the device hears of it.
fn serve<S: Submit, T: UVMUblkTarget>(
    parts: Parts<S>,
    tgt: DeviceTarget<T>,
    report: QueueReport,
    limit: Duration,
) {
    let Parts {
        queue,
        ring,
        runtime,
        ender,
    } = parts;
    let end = runtime.block_on(ring.drive(report.run_slots(queue, tgt)));
    drop(ring);
    // Waits for the work that the target gave to a blocking thread, as a sync
    // whose caller was dropped.
    if ender.ends(runtime, limit) {
        report.end(Ok(end));
    } else {
        report.end(Err(QueueWorkError::EndNotKnown));
        tracing::error!(?end, "the slots ended and work of the target still runs");
    }
}

/// [`QueueWorkers::spawn`] on the ring that `make` gives on the new thread.
pub(crate) fn spawn_queue<S: Submit, T: UVMUblkTarget>(
    threads: QueueThreads,
    make: impl FnOnce() -> io::Result<S> + Send + 'static,
    qid: u16,
    dev_info: ublk_sys::ublksrv_ctrl_dev_info,
    cdev: Arc<CharDev>,
    tgt: DeviceTarget<T>,
    report: QueueReport,
) -> io::Result<()> {
    // No buffer: the send succeeds only when the caller takes it, so a thread
    // whose caller gave up does not serve.
    let (ready, set) = sync_channel(0);
    let not_known = Arc::clone(&report.not_known);
    let lock = report.lock;
    let (setup_from, setup_limit) = (report.setup_from, report.setup_limit);
    thread::Builder::new()
        .name(format!("ublk-q-{}-{qid}", dev_info.dev_id))
        .spawn(
            move || match set_up(make, qid, dev_info, cdev, threads.submit_limit) {
                Ok(parts) => {
                    if ready.send(Ok(())).is_ok() {
                        serve(parts, tgt, report, threads.end_limit);
                    } else {
                        drop(parts);
                        drop(tgt);
                        drop(report);
                    }
                }
                Err(error) => {
                    drop(tgt);
                    drop(ready.send(Err(error)));
                }
            },
        )?;
    match set.recv_timeout(setup_limit.saturating_sub(setup_from.elapsed())) {
        Ok(set_up) => set_up,
        Err(RecvTimeoutError::Disconnected) => {
            Err(io::Error::other("the queue thread ended in its setup"))
        }
        Err(RecvTimeoutError::Timeout) => {
            not_known.store(true, Ordering::SeqCst);
            if let Some(lock) = lock {
                lock.mark_end_not_known();
            }
            Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "the queue thread is not set up in time: not known",
            ))
        }
    }
}
