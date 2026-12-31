// Ported from AgentENV storage/ublk/src/dev.rs L15-67 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/ublk/src/dev.rs L69-122 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/ublk/src/dev.rs L133-175 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/ublk/src/dev.rs L273-273 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/ublk/src/dev.rs L373-427 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/ublk/src/dev.rs L431-465 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/ublk/src/dev.rs L467-485 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/ublk/src/dev.rs L487-539 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
//! A ublk device with its target: add it or attach to it by user recovery,
//! start a worker for each of its queues, and start or resume it. Another
//! process stops and deletes it ([`end_device`](crate::end_device)).
//!
//! The thread of a queue, with its ring, is a [`QueueWorkers`]:
//! [`QueueThreads`](crate::QueueThreads).

use std::fs::File;
use std::future::{Future, pending, poll_fn};
use std::io;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use pplx_space_ublk_uapi as ublk_sys;
use tokio::sync::{oneshot, watch};
use tokio::time::timeout_at;

use crate::ServerLock;
use crate::ctrl::{Deleted, deadline, delete_unstarted, not_known};
use crate::failure::{FailureSender, publish};
use crate::served::CharDev;
use crate::server_lock::{PendingEnd, Refusal};
use crate::{
    CommandEnd, CtrlError, CtrlOp, CtrlPort, DeviceTarget, QueueEnd, QueueError, QueueReport,
    ServeFailure, ServeFailureKind, UVMUblkCtrl, UVMUblkTarget, WriteMethod, ublk_caps,
};

/// The end of a command that can change the device or its file, counted on the
/// lock of the target before the command is sent. Dropped, it marks the lock.
#[must_use]
struct Sending(Option<PendingEnd>);

impl Sending {
    /// For the first command of a call that changes the device: refused, with
    /// nothing counted, on a lock that is marked or busy.
    fn first(lock: Option<&'static ServerLock>, dev_id: u32) -> Result<Self, DevError> {
        lock.map(ServerLock::first_end)
            .transpose()
            .map(Self)
            .map_err(|refusal| DevError::refused_lock(refusal, dev_id))
    }

    fn known(self) {
        if let Some(end) = self.0 {
            end.known();
        }
    }

    /// The count of a call that may have sent nothing: taken off then.
    fn only_if(self, sent: bool) -> Option<Self> {
        if sent {
            return Some(self);
        }
        self.known();
        None
    }
}

/// [`may_serve`], and the limit of the call has not passed.
fn may_send(
    lock: Option<&ServerLock>,
    dev_id: u32,
    deadline: tokio::time::Instant,
) -> Result<(), DevError> {
    may_serve(lock, dev_id)?;
    if tokio::time::Instant::now() >= deadline {
        if let Some(lock) = lock {
            lock.mark_end_not_known();
        }
        return Err(DevError::NotKnownAtLimit { dev_id });
    }
    Ok(())
}

/// The end of a call whose limit passed.
fn passed(lock: Option<&'static ServerLock>, dev_id: u32, call: &'static str) -> DevError {
    // The mark and the log of each step with no known end.
    let _ = not_known(lock, dev_id, call);
    DevError::NotKnownAtLimit { dev_id }
}

/// One step of a call with a limit: it is not begun, and not polled again,
/// from `deadline` on.
async fn step<T>(
    deadline: tokio::time::Instant,
    lock: Option<&'static ServerLock>,
    dev_id: u32,
    call: &'static str,
    step: impl Future<Output = Result<T, DevError>>,
) -> Result<T, DevError> {
    within(before(deadline, step).await, deadline, lock, dev_id, call)
}

/// What a call with a limit answers, from what [`before`] gave.
fn within<T>(
    ended: Option<Result<T, DevError>>,
    deadline: tokio::time::Instant,
    lock: Option<&'static ServerLock>,
    dev_id: u32,
    call: &'static str,
) -> Result<T, DevError> {
    match ended {
        // The queue setup gets what is left of the call and runs out with it.
        Some(Err(DevError::SpawnWorker { source, .. }))
            if source.kind() == io::ErrorKind::TimedOut
                && tokio::time::Instant::now() >= deadline =>
        {
            Err(passed(lock, dev_id, call))
        }
        Some(ended) => ended,
        None => Err(passed(lock, dev_id, call)),
    }
}

/// `call`, or `None` from `deadline` on. The deadline is looked at first, so
/// `call` is not polled again, and sends nothing, once it has passed.
async fn before<F: Future>(deadline: tokio::time::Instant, call: F) -> Option<F::Output> {
    let mut limit = pin!(tokio::time::sleep_until(deadline));
    let mut call = pin!(call);
    poll_fn(|cx| {
        if limit.as_mut().poll(cx).is_ready() {
            return Poll::Ready(None);
        }
        call.as_mut().poll(cx).map(Some)
    })
    .await
}

/// Before a later command of a call: a mark that was set since the count of
/// the call was taken refuses it. The count itself is not asked for.
fn unmarked(lock: Option<&ServerLock>, dev_id: u32) -> Result<(), DevError> {
    if lock.is_some_and(ServerLock::is_end_not_known) {
        return Err(DevError::EarlierEndNotKnown { dev_id });
    }
    Ok(())
}

/// Asked right before each command that adds, recovers or serves a device: the
/// lock is not marked, and no queue failure was told on it.
fn may_serve(lock: Option<&ServerLock>, dev_id: u32) -> Result<(), DevError> {
    unmarked(lock, dev_id)?;
    if lock.is_some_and(ServerLock::failure_told) {
        return Err(DevError::EarlierFailureTold { dev_id });
    }
    Ok(())
}

/// The time limits of a device handle. The caller gives each one; there is no
/// default. The limits of the commands are [`CtrlLimits`](crate::CtrlLimits),
/// of the control handle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DevLimits {
    /// How long [`UVMUblkDev::start`] or [`UVMUblkDev::resume`] waits for the
    /// setup of the queue workers of a device, all together.
    pub queue_setup: Duration,
    /// How long [`UVMUblkDevBuilder::build`] or
    /// [`UVMUblkDevBuilder::recover`] tries to open the char device.
    pub cdev_open: Duration,
}

/// The pause between two tries to open the char device.
const OPEN_PAUSE: Duration = Duration::from_millis(25);

/// Refuses a target that says it writes by `io_uring`, and one that holds a
/// server lock and says it never writes: one of its two answers is wrong.
fn check_write_method<T: UVMUblkTarget>(target: &T, dev_id: u32) -> Result<(), DevError> {
    match target.write_method() {
        WriteMethod::IoUring => Err(DevError::IoUringWrites { dev_id }),
        WriteMethod::NoWrites if !target.write_guard().is_read_only() => {
            Err(DevError::NoWritesUnderLock { dev_id })
        }
        WriteMethod::NoWrites | WriteMethod::SystemCall => Ok(()),
    }
}

/// Why a device was not built, recovered, started or resumed, or is still
/// served.
#[derive(Debug, thiserror::Error)]
pub enum DevError {
    #[error("the target of ublk device {dev_id} writes and holds no lock of its write file")]
    WritableWithoutLock { dev_id: u32 },
    /// The target answered [`WriteMethod::IoUring`](crate::WriteMethod::IoUring).
    /// No command was sent.
    #[error("the target of ublk device {dev_id} writes by io_uring, which is refused")]
    IoUringWrites { dev_id: u32 },
    /// The target holds a server lock, as one that writes does, and answered
    /// [`WriteMethod::NoWrites`](crate::WriteMethod::NoWrites). No command was
    /// sent.
    #[error("the target of ublk device {dev_id} holds a server lock and says it never writes")]
    NoWritesUnderLock { dev_id: u32 },
    /// The limit of a [`UVMUblkDevBuilder::recover`], [`UVMUblkDev::start`] or
    /// [`UVMUblkDev::resume`] passed. The lock is marked: the volume stays held.
    #[error("the limit passed: the state of ublk device {dev_id} is not known")]
    NotKnownAtLimit { dev_id: u32 },
    #[error("ublk device id {dev_id} is in use")]
    IdInUse { dev_id: u32 },
    #[error("ublk control command")]
    Ctrl(#[from] CtrlError),
    #[error("do not set target")]
    NoTarget,
    #[error("open {} failed at try {attempts}", path.display())]
    OpenCdev {
        path: PathBuf,
        attempts: u32,
        #[source]
        source: io::Error,
    },
    /// The char device did not open and the delete of the added device
    /// failed too: the device is still in the kernel.
    #[error("open {} failed at try {attempts}, and the device is not deleted: {delete}", path.display())]
    CdevNotDeleted {
        path: PathBuf,
        attempts: u32,
        #[source]
        source: io::Error,
        delete: CtrlError,
    },
    #[error("device state is not dead: {state}")]
    NotDead { state: u16 },
    /// A queue failed while `start` or `resume` had not returned.
    ///
    /// Requests can be open then, and this crate does not answer them. End the
    /// process, and end the device from another one with
    /// [`end_device`](crate::end_device). Recovery gives the requests again only on a device with both
    /// `UBLK_F_USER_RECOVERY` and `UBLK_F_USER_RECOVERY_REISSUE`. A write that
    /// was in progress can still reach the file until the process has ended.
    #[error("queue {} of the device failed ({:?}): {}", .0.qid, .0.kind, .0.cause)]
    ServeFailed(ServeFailure),
    /// A queue failed while `START_DEV` waited, and the command ended well all
    /// the same: the device was live. Nothing was sent to stop or delete it.
    /// End the process.
    #[error("a queue failed and the device was live: {failure:?}")]
    ServedAfterFailure { failure: ServeFailure },
    /// A queue failed while `END_USER_RECOVERY` waited, and the command ended
    /// well all the same. The device still stands: nothing was sent to stop or
    /// delete it. End this process with a failure, so that the kernel
    /// quiesces the device and it can be recovered again.
    #[error("a queue failed and the recovered device still stands: {0:?}")]
    RecoveredAfterFailure(ServeFailure),
    /// A queue failed while `START_DEV` or `END_USER_RECOVERY` waited, and the
    /// end of the command did not come. `state` is what the driver then said
    /// of the device. Nothing else was sent.
    #[error("a queue failed and the end of the command is not known, state {state:?}: {failure:?}")]
    EndNotKnown {
        failure: ServeFailure,
        state: Option<u16>,
    },
    /// The [`ServerLock`](crate::ServerLock) of the target holds an end that is
    /// not known, of this handle or of another. Nothing that changes the
    /// device was sent. Only the end of the process clears it.
    #[error(
        "ublk device {dev_id}: an earlier end on the lock of its write file is not known, \
         end the process"
    )]
    EarlierEndNotKnown { dev_id: u32 },
    /// A queue failure was told on the [`ServerLock`](crate::ServerLock) of the
    /// target, of this handle or of another. The device that failed can still
    /// hold writes to the same write file. Nothing that changes a device was
    /// sent after the failure was told. Only a new server process serves again.
    #[error(
        "ublk device {dev_id}: a queue failure was told on the lock of its write file, \
         end the process"
    )]
    EarlierFailureTold { dev_id: u32 },
    /// A command of a call that still runs is counted on the lock of the
    /// target. Nothing that changes the device was sent. Try again when that
    /// call has ended.
    #[error(
        "ublk device {dev_id}: a command on the lock of its write file is in flight, try again"
    )]
    LockBusy { dev_id: u32 },
    /// The device was read with a flag that this crate neither asks for nor
    /// expects the driver to set. The call that read it sent nothing that
    /// changes the device.
    #[error("ublk device {dev_id} has flags that this crate did not ask for: {flags}")]
    UnaskedFlags { dev_id: u32, flags: String },
    /// A `STOP_DEV` or a delete that this process sent for the number has no
    /// known end, so this process does not serve it. End the process.
    #[error("this process sent a stop or a delete for ublk device {dev_id} that has no known end")]
    EndsHere { dev_id: u32 },
    #[error("the workers of this handle were spawned already")]
    WorkersSpawned,
    /// [`UVMUblkDev::wait_stop_and_close`] met its limit: a queue worker still
    /// runs, so the device was not stopped yet or a request is open.
    #[error("ublk device {dev_id} still serves at the limit")]
    StillServed { dev_id: u32 },
    #[error("device state is not quiesced: {state}")]
    NotQuiesced { state: u16 },
    #[error("spawn ublk queue worker qid={qid}")]
    SpawnWorker {
        qid: u16,
        #[source]
        source: io::Error,
    },
    #[error("ublk device {dev_id} has no user recovery: flags {flags:#x}")]
    NoUserRecovery { dev_id: u32, flags: u64 },
    /// The device carries the owner tag of another. No recovery was started,
    /// or one was started and was not ended: see
    /// [`UVMUblkDevBuilder::recover`].
    #[error("ublk device {dev_id} has the owner tag {found:#x}, not {expected:#x}")]
    OtherOwner {
        dev_id: u32,
        expected: u64,
        found: u64,
    },
    /// The device carries no owner tag (0), or the handle was built with none.
    #[error("ublk device {dev_id} has no owner tag")]
    NoOwnerTag { dev_id: u32 },
    /// `GET_DEV_INFO` gave no owner tag to compare.
    #[error("the owner tag of ublk device {dev_id} was not read")]
    OwnerNotRead {
        dev_id: u32,
        #[source]
        source: CtrlError,
    },
    #[error("ublk device {dev_id} is dead: there is nothing to recover")]
    NothingToRecover { dev_id: u32 },
    #[error(
        "ublk device {dev_id} does not match its target: \
         the kernel has {kernel:?}, the target {target:?}"
    )]
    GeometryMismatch {
        dev_id: u32,
        kernel: Geometry,
        target: Geometry,
    },
}

/// What [`UVMUblkDevBuilder::recover`] compares between the parameters that
/// the kernel has and those of the target.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Geometry {
    pub dev_sectors: u64,
    pub logical_bs_shift: u8,
    pub physical_bs_shift: u8,
    pub attrs: u32,
}

impl Geometry {
    fn of(params: &ublk_sys::ublk_params) -> Self {
        let basic = params.basic;
        Self {
            dev_sectors: basic.dev_sectors,
            logical_bs_shift: basic.logical_bs_shift,
            physical_bs_shift: basic.physical_bs_shift,
            attrs: basic.attrs,
        }
    }
}

/// Why the worker of a queue gave no [`QueueEnd`].
#[derive(Debug, thiserror::Error)]
pub enum QueueWorkError {
    #[error("create uvm ublk queue")]
    Queue(#[from] QueueError),
    #[error("the worker of the queue ended without a result")]
    NoResult,
    /// The slots of the queue ended, and its thread did not get rid of what it
    /// holds within [`QueueThreads::end_limit`](crate::QueueThreads::end_limit).
    /// Work of the target can still run and write. This is not "stopped": end the
    /// process with a failure.
    #[error("the end of the worker of the queue is not known")]
    EndNotKnown,
}

pub(crate) mod sealed {
    pub trait Sealed {}
}

/// Starts the worker of one queue. Sealed, like the two ring traits: no other
/// crate implements it.
///
/// A worker is a thread of this process: the driver takes `START_DEV` and
/// `END_USER_RECOVERY` only from the process that opened the char device
/// (`ublk_ctrl_start_dev`, `ublk_ctrl_end_recovery`; read, not run).
pub trait QueueWorkers<T: UVMUblkTarget>: sealed::Sealed + Send + 'static {
    /// Starts the worker of queue `qid` of the device of `dev_info`, whose
    /// char device is `cdev`, and returns without a wait for it. The worker
    /// runs its slots with [`QueueReport::run_slots`] and tells how its queue
    /// ended to [`QueueReport::end`], after it has dropped every share of
    /// `cdev` that it holds: the number is served until the last one is closed.
    fn spawn(
        &self,
        qid: u16,
        dev_info: ublk_sys::ublksrv_ctrl_dev_info,
        cdev: Arc<CharDev>,
        tgt: DeviceTarget<T>,
        report: QueueReport,
    ) -> io::Result<()>;
}

pub struct UVMUblkDevBuilder<T: UVMUblkTarget, P: CtrlPort, W: QueueWorkers<T>> {
    ctrl: UVMUblkCtrl<P>,
    workers: W,
    tgt: Option<T>,
    limits: DevLimits,
    /// Opened in place of the char device of the id, by the tests.
    cdev_path: Option<PathBuf>,
}

impl<T: UVMUblkTarget, P: CtrlPort, W: QueueWorkers<T>> UVMUblkDevBuilder<T, P, W> {
    pub fn new(ctrl: UVMUblkCtrl<P>, workers: W, limits: DevLimits) -> Self {
        Self {
            ctrl,
            workers,
            limits,
            tgt: None,
            cdev_path: None,
        }
    }

    /// Opens whatever `path` names where the char device of the id would be
    /// opened, with no check that it is a char device and no no-follow check.
    /// Never turn the feature of this on for a binary that is shipped.
    #[cfg(feature = "test-support")]
    pub fn open_in_place_of_cdev(mut self, path: PathBuf) -> Self {
        self.cdev_path = Some(path);
        self
    }

    pub fn set_target(mut self, tgt: T) -> Self {
        self.tgt = Some(tgt);
        self
    }

    /// Create the new Ublk device.
    /// It will send ADD command to ublkdrv, to create /dev/ublcX device.
    ///
    /// When the char device does not open, it deletes the added device with
    /// `DEL_DEV_ASYNC`, after a read of its owner tag and its state, and returns [`DevError::OpenCdev`], or
    /// [`DevError::CdevNotDeleted`] when the device may still be there. A future that is dropped after `ADD_DEV` leaves the device
    /// in the kernel.
    ///
    /// A lock that an end which is not known has marked is
    /// [`DevError::EarlierEndNotKnown`], with no command sent. The lock stays
    /// marked when this is dropped before the device is open, when the end of
    /// `ADD_DEV` is not known, and when an added device is not deleted.
    ///
    /// After a queue failure was told on the lock this is
    /// [`DevError::EarlierFailureTold`], with no command sent, and so are
    /// [`Self::recover`], [`UVMUblkDev::start`] and [`UVMUblkDev::resume`].
    pub async fn build(self) -> Result<UVMUblkDev<T, P, W>, DevError> {
        let tgt = self.tgt.ok_or(DevError::NoTarget)?;

        let mut ctrl = self.ctrl;
        let dev_id = ctrl.dev_info().dev_id;
        // The tag of the builder, before a reply is written over it.
        let owner = NonZeroU64::new(ctrl.dev_info().ublksrv_flags);
        // A device with no tag could not be told from another at its number.
        let Some(owner) = owner else {
            return Err(DevError::NoOwnerTag { dev_id });
        };
        // Before any command, as in `recover`.
        check_write_method(&tgt, dev_id)?;
        let lock = tgt.write_guard().lock();
        if ctrl.numbers.is_ending(dev_id) {
            return Err(DevError::EndsHere { dev_id });
        }
        // Counted until the device is open, or deleted again.
        let sending = Sending::first(lock, dev_id)?;
        tracing::info!(requested_dev_id = dev_id, "try add_dev");
        // Asked again before a second number is tried.
        let added: Result<(), DevError> = ctrl.add_dev_checked(|| may_serve(lock, dev_id)).await;
        if added.is_ok()
            && let Some(lock) = lock
        {
            lock.forget_delete(ctrl.dev_info().dev_id);
        }
        let sending = match &added {
            Ok(()) => Some(sending),
            Err(error) => {
                if !matches!(
                    error,
                    DevError::Ctrl(CtrlError::Lost { .. } | CtrlError::EndNotKnown { .. })
                ) {
                    sending.known();
                }
                None
            }
        };
        match added {
            Ok(()) => {}
            Err(DevError::Ctrl(CtrlError::Request {
                op: CtrlOp::AddDev,
                source,
            })) if source.raw_os_error() == Some(libc::EEXIST) => {
                return Err(DevError::IdInUse { dev_id });
            }
            Err(error) => return Err(error),
        }
        tracing::info!(
            dev_id = ctrl.dev_info().dev_id,
            "device has been added to ublkdrv"
        );
        let params = tgt.ublk_dev_params(ctrl.dev_info());
        let path = self.cdev_path.unwrap_or_else(|| ctrl.get_cdev_path());
        // Served from here: a stop or a delete of this process is refused. An
        // error drops this first. A number whose stop or delete by this
        // process has no known end is not served, and nothing is sent for it.
        let opened = match ctrl.numbers.serve(ctrl.dev_info().dev_id) {
            Ok(served) => {
                let file = open_cdev(&path, self.limits.cdev_open).await;
                file.map(|file| CharDev::new(file, served))
            }
            Err(_) => Err((0, io::Error::from_raw_os_error(libc::EBUSY))),
        };
        let cdev = match opened {
            Ok(cdev) => cdev,
            // No file of this process is open on the device, so the wait of
            // the kernel in `DEL_DEV` cannot be for this process.
            Err((attempts, source)) => {
                let limit = ctrl.limits.command_end;
                // The one delete with no `STOP_DEV` of another process before
                // it: a device that never started has no request to wait for.
                // `START_DEV` is sent only by `start` on the handle that this
                // call returns, so it cannot come before this. The read before
                // the delete has to say so too.
                let delete = match delete_unstarted(&mut ctrl, owner, lock, limit).await {
                    Ok(Deleted::Gone) => {
                        // Added and deleted again: nothing is left.
                        if let Some(sending) = sending {
                            sending.known();
                        }
                        return Err(DevError::OpenCdev {
                            path,
                            attempts,
                            source,
                        });
                    }
                    Ok(_) => CtrlError::EndNotKnown { op: CtrlOp::DelDev },
                    Err(error) => error,
                };
                return Err(DevError::CdevNotDeleted {
                    path,
                    attempts,
                    source,
                    delete,
                });
            }
        };
        if let Some(sending) = sending {
            sending.known();
        }

        let (unspawned, failures) = watch::channel(None);
        Ok(UVMUblkDev {
            ctrl,
            params,
            cdev: Some(Arc::new(cdev)),
            tgt: DeviceTarget::from(Arc::new(tgt)),
            workers: self.workers,
            queues: Vec::new(),
            unspawned: Some(unspawned),
            failures,
            owner: Some(owner),
            setup_limit: self.limits.queue_setup,
        })
    }

    /// Attach to an existing device whose server has exited, by ublk user
    /// recovery. The control handle is built with the id of the device. Call
    /// [`UVMUblkDev::resume`] on the result to serve it again.
    ///
    /// The old server is seen ended, by the lock; reaping it is the process
    /// manager's. A writable target holds the [`ServerLock`](crate::ServerLock)
    /// of its write file, which every server of the device holds for as long
    /// as its process lives. The caller ends every process of the old server,
    /// takes the lock, makes the target from it, and then calls this and
    /// `resume`. A target that answers [`WriteGuard::ReadOnly`](crate::WriteGuard::ReadOnly) and whose
    /// parameters are not read-only is [`DevError::WritableWithoutLock`], with
    /// no command sent.
    ///
    /// `owner_tag` is the tag that the first server of this volume gave to
    /// [`UVMUblkCtrlBuilder::owner_tag`](crate::UVMUblkCtrlBuilder::owner_tag).
    /// The driver keeps it for the life of the device. It is read before the
    /// first command that changes the device, and again after the recovery has
    /// started and the char device is open, before any queue fetches. A device
    /// with another tag ([`DevError::OtherOwner`]), with none
    /// ([`DevError::NoOwnerTag`]) or whose tag is not read
    /// ([`DevError::OwnerNotRead`]) is refused. At the first read nothing has
    /// changed. At the second one the recovery has started and is not ended:
    /// the char device is closed again, no queue has fetched, no
    /// `END_USER_RECOVERY`, `STOP_DEV` or `DEL_DEV` is sent, and the handle is
    /// consumed, so it cannot reach [`UVMUblkDev::resume`]. The device stays
    /// quiesced (read, not run).
    ///
    /// The tag tells two volumes apart only if no two volumes are given the
    /// same one. That is the caller's duty.
    ///
    /// When the lock is not got by its limit, do not delete the device: the
    /// volume stays held, and is not served anywhere until the old process is
    /// shown gone or its host is.
    ///
    /// The target must give the size, the block sizes and the attributes that
    /// the kernel has, or this fails before it starts the recovery.
    ///
    /// `START_USER_RECOVERY` answers `EBUSY` until the old server has released
    /// the char device and the device is quiesced, so it is sent again until
    /// `limit`. When the last answer at the limit is `EBUSY`, this is that error
    /// of the command: nothing has changed, the lock is not marked, and the
    /// call can be made again.
    ///
    /// `limit` is one time for the whole call: the reads of the device, the
    /// start of the recovery and the open of the char device, which also has
    /// [`DevLimits::cdev_open`]. In every other case past it this is
    /// [`DevError::NotKnownAtLimit`]: the recovery may have started or not, the
    /// lock is marked, nothing more is sent, and nothing is stopped or deleted.
    /// A limit too long for the clock to hold, such as [`Duration::MAX`], is
    /// taken as 30 years. The runtime must have a timer.
    ///
    /// The limit ends the wait of this process. It takes no command back:
    /// `START_USER_RECOVERY` can still take effect after the answer, a command
    /// that waits in the kernel can keep the process from ending, and an
    /// `open` that blocks its thread is not interrupted.
    ///
    /// A dead device is [`DevError::NothingToRecover`] with no further command:
    /// the driver answers `START_USER_RECOVERY` on it with `EBUSY` for ever
    /// (`ublk_ctrl_start_recovery`; read, not run). A live device is not
    /// refused: its old server may be ending, and `EBUSY` is tried again until
    /// the kernel has quiesced it.
    ///
    /// The driver refuses `START_USER_RECOVERY` with `EBUSY` while a file of
    /// the char device is open (`ublk_ctrl_start_recovery`; read, not run),
    /// so the open comes after it. The char device takes one open at a time
    /// (`ublk_ch_open`; read, not run).
    ///
    /// When the char device does not open, this returns [`DevError::OpenCdev`] and
    /// deletes nothing: the device is a disk in use and stays quiesced. Upstream's
    /// notes say that with some drivers a second recovery, after one that did not
    /// finish, fails with `EINVAL` or crashes the kernel (read, not run). In the
    /// driver source read for this port, `START_USER_RECOVERY` is accepted again
    /// while the char device is closed and the device is quiesced
    /// (`ublk_ctrl_start_recovery`; read, not run).
    /// [`end_device`](crate::end_device) from another process is the sure way out.
    pub async fn recover(
        self,
        limit: Duration,
        owner_tag: NonZeroU64,
    ) -> Result<UVMUblkDev<T, P, W>, DevError> {
        let deadline = deadline(limit);
        let tgt = self.tgt.ok_or(DevError::NoTarget)?;

        let mut ctrl = self.ctrl;
        let dev_id = ctrl.dev_info().dev_id;
        // Before any command, so with the device info of the handle.
        let attrs = tgt.ublk_dev_params(ctrl.dev_info()).basic.attrs;
        if tgt.write_guard().is_read_only() && attrs & ublk_sys::UBLK_ATTR_READ_ONLY == 0 {
            return Err(DevError::WritableWithoutLock { dev_id });
        }
        check_write_method(&tgt, dev_id)?;
        // Before any command: a recovery that started and then cannot be
        // resumed leaves the device in an unfinished recovery.
        let lock = tgt.write_guard().lock();
        if let Some(refusal) = lock.and_then(ServerLock::serve_refusal) {
            return Err(DevError::refused_lock(refusal, dev_id));
        }
        // Before any command, until the char device is closed or this fails.
        let served = ctrl.numbers.serve(dev_id);
        let served = served.map_err(|_| DevError::EndsHere { dev_id })?;
        let owner = check_owner(&mut ctrl, owner_tag);
        step(deadline, lock, dev_id, "recover", owner).await?;
        let flags = ctrl.dev_info().flags;
        if flags & ublk_caps::USER_RECOVERY_FLAGS != ublk_caps::USER_RECOVERY_FLAGS {
            return Err(DevError::NoUserRecovery { dev_id, flags });
        }
        if ctrl.dev_info().state == ublk_sys::UBLK_S_DEV_DEAD as u16 {
            return Err(DevError::NothingToRecover { dev_id });
        }
        check_flags(ctrl.dev_info())?;

        let params = tgt.ublk_dev_params(ctrl.dev_info());
        let kernel = async { Ok(ctrl.get_params().await?) };
        let kernel = step(deadline, lock, dev_id, "recover", kernel).await?;
        let kernel = Geometry::of(&kernel);
        let target = Geometry::of(&params);
        if kernel != target {
            return Err(DevError::GeometryMismatch {
                dev_id,
                kernel,
                target,
            });
        }

        // The first command that changes the device. The wait for it is not a
        // `step`: an `EBUSY` at the limit has a known end.
        may_send(lock, dev_id, deadline)?;
        let started = ctrl.start_user_recovery_counted(deadline, |counted| {
            if counted.is_some() {
                return may_serve(lock, dev_id);
            }
            *counted = Sending::first(lock, dev_id)?.0;
            Ok(())
        });
        match started.await {
            Err(DevError::Ctrl(CtrlError::Lost { .. }))
                if tokio::time::Instant::now() >= deadline =>
            {
                return Err(passed(lock, dev_id, "recover"));
            }
            started => started?,
        }
        tracing::info!(dev_id, "ublk device entered user recovery");
        let path = self.cdev_path.unwrap_or_else(|| ctrl.get_cdev_path());
        let cdev = async {
            let opened = open_cdev(&path, self.limits.cdev_open).await;
            opened.map_err(|(attempts, source)| DevError::OpenCdev {
                path: path.clone(),
                attempts,
                source,
            })
        };
        let cdev = step(deadline, lock, dev_id, "recover", cdev).await?;
        let cdev = CharDev::new(cdev, served);
        // Read again, with the char device open: the number is now held, and
        // no queue has fetched. A refusal drops the file and the handle.
        let owner = check_owner(&mut ctrl, owner_tag);
        step(deadline, lock, dev_id, "recover", owner).await?;

        let (unspawned, failures) = watch::channel(None);
        Ok(UVMUblkDev {
            ctrl,
            params,
            cdev: Some(Arc::new(cdev)),
            tgt: DeviceTarget::from(Arc::new(tgt)),
            workers: self.workers,
            queues: Vec::new(),
            unspawned: Some(unspawned),
            failures,
            owner: Some(owner_tag),
            setup_limit: self.limits.queue_setup,
        })
    }
}

/// Reads the device info and refuses a device whose owner tag is not `owner`.
async fn check_owner<P: CtrlPort>(
    ctrl: &mut UVMUblkCtrl<P>,
    owner: NonZeroU64,
) -> Result<(), DevError> {
    let dev_id = ctrl.dev_info().dev_id;
    ctrl.get_dev_info()
        .await
        .map_err(|source| DevError::OwnerNotRead { dev_id, source })?;
    same_owner(ctrl.dev_info(), owner)
}

/// Refuses a device info whose owner tag is not `owner`.
fn same_owner(
    dev_info: &ublk_sys::ublksrv_ctrl_dev_info,
    owner: NonZeroU64,
) -> Result<(), DevError> {
    let dev_id = dev_info.dev_id;
    match dev_info.ublksrv_flags {
        found if found == owner.get() => Ok(()),
        0 => Err(DevError::NoOwnerTag { dev_id }),
        found => Err(DevError::OtherOwner {
            dev_id,
            expected: owner.get(),
            found,
        }),
    }
}

/// Open `/dev/ublkcN`, retrying while udev creates it and applies permissions.
/// The error is the number of the last try and its cause.
async fn open_cdev(path: &Path, limit: Duration) -> Result<File, (u32, io::Error)> {
    let start = tokio::time::Instant::now();
    let mut attempts: u32 = 1;
    loop {
        match File::options().read(true).write(true).open(path) {
            Ok(file) => return Ok(file),
            Err(err)
                if matches!(
                    err.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::PermissionDenied
                ) && start.elapsed() < limit =>
            {
                attempts = attempts.saturating_add(1);
                let left = limit.saturating_sub(start.elapsed());
                tokio::time::sleep(OPEN_PAUSE.min(left)).await;
            }
            Err(source) => return Err((attempts, source)),
        }
    }
}

impl DevError {
    fn refused_lock(refusal: Refusal, dev_id: u32) -> Self {
        match refusal {
            Refusal::Marked => Self::EarlierEndNotKnown { dev_id },
            Refusal::Busy => Self::LockBusy { dev_id },
            Refusal::FailureTold => Self::EarlierFailureTold { dev_id },
        }
    }
}

/// The flags that `ADD_DEV` of the driver sets by itself
/// (`ublk_ctrl_add_dev`): `URING_CMD_COMP_IN_TASK` (1), `CMD_IOCTL_ENCODE`
/// (6), `PER_IO_DAEMON` (13), `BUF_REG_OFF_DAEMON` (14) and `SAFE_STOP_DEV`
/// (17).
const DRIVER_FLAGS: u64 = 1 << 1 | 1 << 6 | 1 << 13 | 1 << 14 | 1 << 17;

/// The flags of the driver's header that are neither asked for nor set by the
/// driver. Each changes how data moves or what the driver does with a device.
const UNASKED_FLAGS: [(u32, &str); 14] = [
    (0, "SUPPORT_ZERO_COPY"),
    (2, "NEED_GET_DATA"),
    (5, "UNPRIVILEGED_DEV"),
    (7, "USER_COPY"),
    (8, "ZONED"),
    (9, "USER_RECOVERY_FAIL_IO"),
    (10, "UPDATE_SIZE"),
    (11, "AUTO_BUF_REG"),
    (12, "QUIESCE"),
    (15, "BATCH_IO"),
    (16, "INTEGRITY"),
    (18, "NO_AUTO_PART_SCAN"),
    (19, "SHMEM_ZC"),
    (20, "IO_DESC_SIZE"),
];

/// Refuses a device whose slots this crate may not serve right.
fn check_flags(dev_info: &ublk_sys::ublksrv_ctrl_dev_info) -> Result<(), DevError> {
    let unasked = dev_info.flags & !(ublk_caps::USER_RECOVERY_FLAGS | DRIVER_FLAGS);
    if unasked == 0 {
        return Ok(());
    }
    let names = (0..u64::BITS)
        .filter(|bit| unasked & 1 << bit != 0)
        .map(|bit| {
            UNASKED_FLAGS
                .iter()
                .find(|(known, _)| *known == bit)
                .map_or_else(|| format!("bit {bit}"), |(_, name)| (*name).to_owned())
        })
        .collect::<Vec<_>>();
    Err(DevError::UnaskedFlags {
        dev_id: dev_info.dev_id,
        flags: names.join(", "),
    })
}

/// The worker of one queue as the handle sees it.
enum Queue {
    Running(oneshot::Receiver<Result<QueueEnd, QueueWorkError>>),
    /// And whether `next_queue_end` has given it.
    Ended(Result<QueueEnd, QueueWorkError>, bool),
}

impl Queue {
    /// Takes how the queue ended when its worker has sent it, and says whether
    /// the worker has ended.
    fn poll_end(&mut self, cx: &mut Context<'_>) -> bool {
        if let Self::Running(result) = self {
            let Poll::Ready(sent) = Pin::new(result).poll(cx) else {
                return false;
            };
            let end = sent.unwrap_or(Err(QueueWorkError::NoResult));
            if let Err(err) = &end {
                tracing::error!(?err, "queue task failed");
            }
            *self = Self::Ended(end, false);
        }
        true
    }
}

/// Runs `command`, which the kernel completes only when every slot of every
/// queue has fetched, and ends with [`DevError::ServeFailed`] when a queue
/// fails or ends first. Both are looked at before the command, so it is not
/// sent after one. A command that is dropped here stays with the handle.
async fn unless_a_queue_ends<E: Into<DevError>>(
    failures: &watch::Receiver<Option<ServeFailure>>,
    queues: &mut [Queue],
    command: impl Future<Output = Result<(), E>>,
) -> Result<(), DevError> {
    let mut changes = failures.clone();
    // Only to wake this wait at the first failure.
    let mut changed = pin!(async move {
        let _ = changes.wait_for(Option::is_some).await;
        pending::<()>().await
    });
    let mut command = pin!(command);
    poll_fn(|cx| {
        // The ends before the failure: a queue tells its failure before its end.
        let ended = (0u16..)
            .zip(queues.iter_mut())
            .filter_map(|(qid, queue)| queue.poll_end(cx).then_some(qid))
            .last();
        let woken = changed.as_mut().poll(cx);
        debug_assert!(woken.is_pending());
        if let Some(failure) = failures.borrow().clone() {
            return Poll::Ready(Err(DevError::ServeFailed(failure)));
        }
        if let Some(qid) = ended {
            return Poll::Ready(Err(DevError::ServeFailed(ServeFailure {
                qid,
                tag: None,
                kind: ServeFailureKind::Ended,
                cause: "the queue ended while the device did not serve yet".to_owned(),
            })));
        }
        command.as_mut().poll(cx).map_err(Into::into)
    })
    .await
}

/// What [`UVMUblkDev::start`] tells about the device that it started.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Started {
    /// True when the device has both `UBLK_F_USER_RECOVERY` and
    /// `UBLK_F_USER_RECOVERY_REISSUE`. A device without them can never be
    /// recovered. The owner records it.
    pub user_recovery: bool,
}

/// The basic abstraction of ublk device.
/// The implementation can embed this structure into its device implementation.
pub struct UVMUblkDev<T: UVMUblkTarget, P: CtrlPort, W: QueueWorkers<T>> {
    /// Private: a command sent through it would be counted on no lock.
    ///
    /// ```compile_fail,E0616
    /// use pplx_space_ublk_transport::{CtrlPort, DeviceTarget, QueueWorkers, UVMUblkDev, UVMUblkTarget};
    /// fn reach<T: UVMUblkTarget, P: CtrlPort, W: QueueWorkers<T>>(dev: &UVMUblkDev<T, P, W>) {
    ///     let _ = &dev.ctrl;
    /// }
    /// ```
    ctrl: UVMUblkCtrl<P>,
    params: ublk_sys::ublk_params,
    /// /dev/ublkcN
    cdev: Option<Arc<CharDev>>,
    tgt: DeviceTarget<T>,
    workers: W,
    queues: Vec<Queue>,
    /// The sender of the failures, taken at the first spawn: the reports of
    /// the workers then hold the only ones, and the channel closes when the
    /// last worker ends. `queues` cannot tell a spawn: a wait empties it.
    unspawned: Option<FailureSender>,
    failures: watch::Receiver<Option<ServeFailure>>,
    /// The owner tag that the device must have when it is resumed.
    owner: Option<NonZeroU64>,
    /// [`DevLimits::queue_setup`].
    setup_limit: Duration,
}

impl<T: UVMUblkTarget, P: CtrlPort, W: QueueWorkers<T>> UVMUblkDev<T, P, W> {
    /// The setup of the queues gets no more than what is left of the call.
    fn setup_within(&mut self, deadline: tokio::time::Instant) {
        let left = deadline.saturating_duration_since(tokio::time::Instant::now());
        self.setup_limit = self.setup_limit.min(left);
    }

    /// Start the ublk device.
    /// 1. Create queue workers.
    /// 2. Send set_params command to ublkdrv.
    /// 3. Send start_dev command to ublkdrv.
    ///
    /// After this function return, the /dev/ublkbX has already been created.
    ///
    /// The workers must fetch before `START_DEV` completes. An error after a
    /// worker was spawned leaves the workers that run: they end when another
    /// process stops the device, but not after a queue failure (below).
    ///
    /// Requests can be open then, and this crate does not answer them. End the
    /// process, and end the device from another one with
    /// [`end_device`](crate::end_device), which sends nothing while this
    /// process lives. Recovery gives the requests again only on a device
    /// with both `UBLK_F_USER_RECOVERY` and `UBLK_F_USER_RECOVERY_REISSUE`. A
    /// write that was in progress can still reach the file until the process
    /// has ended.
    ///
    /// A handle spawns its workers once. After the first spawn, also one that
    /// failed, this returns [`DevError::WorkersSpawned`] and sends nothing.
    ///
    /// When a queue fails or ends before `START_DEV` has completed (see
    /// [`Self::failures`]), this ends the command as
    /// [`UVMUblkCtrl::end_waiting_command`] does, with
    /// [`CtrlLimits::command_end`](crate::CtrlLimits::command_end). It is
    /// [`DevError::ServeFailed`] when the command ended with no effect,
    /// [`DevError::ServedAfterFailure`] when the device was live, which then stays,
    /// and [`DevError::EndNotKnown`] when no end came.
    ///
    /// The call blocks its thread while the workers are set up, for at most
    /// [`DevLimits::queue_setup`] for all the queues together, and no timer or
    /// task of that thread runs meanwhile. An async caller runs it on a
    /// blocking thread.
    ///
    /// `limit` is one time for the whole call: the reads of the device, the
    /// setup of the queues, each command, and what follows a queue that
    /// failed. Past it this is [`DevError::NotKnownAtLimit`]: the lock is
    /// marked and nothing more is sent. The runtime must have a timer.
    ///
    /// The limit ends the wait of this process. It takes no command back:
    /// `START_DEV` can still make the device live after the answer, and a
    /// command that waits in the kernel can keep the process from ending.
    #[tracing::instrument(skip_all, fields(dev_id), err(Debug))]
    pub async fn start(&mut self, limit: Duration) -> Result<Started, DevError> {
        let deadline = deadline(limit);
        let (lock, dev_id) = (self.lock(), self.ctrl.dev_info().dev_id);
        let started = before(deadline, self.start_by(deadline)).await;
        within(started, deadline, lock, dev_id, "start")
    }

    async fn start_by(&mut self, deadline: tokio::time::Instant) -> Result<Started, DevError> {
        self.check_not_spawned()?;
        self.check_ends_known()?;
        // update the newest dev info
        self.ctrl.get_dev_info().await?;
        let dev_info = *self.ctrl.dev_info();
        if dev_info.state != ublk_sys::UBLK_S_DEV_DEAD as u16 {
            return Err(DevError::NotDead {
                state: dev_info.state,
            });
        }
        check_flags(&dev_info)?;
        tracing::Span::current().record("dev_id", dev_info.dev_id);
        let lock = self.lock();
        self.setup_within(deadline);
        let sending = self.spawn_counted(lock, dev_info)?;
        let (ctrl, params) = (&mut self.ctrl, self.params);
        // Set only when the first command is sent.
        let mut sent = false;
        // start the device, send command to ublkdrv
        let started = unless_a_queue_ends(&self.failures, &mut self.queues, async {
            may_send(lock, dev_info.dev_id, deadline)?;
            sent = true;
            ctrl.set_params(params).await?;
            ctrl.start_dev_checked(|| may_send(lock, dev_info.dev_id, deadline))
                .await?;
            Ok::<(), DevError>(())
        })
        .await;
        let sending = sending.only_if(sent);
        self.end_after(started, sending, CtrlOp::StartDev).await?;
        Ok(Started {
            user_recovery: dev_info.flags & ublk_caps::USER_RECOVERY_FLAGS
                == ublk_caps::USER_RECOVERY_FLAGS,
        })
    }

    /// When a queue failed while `START_DEV` or `END_USER_RECOVERY` waited,
    /// waits for the end of that command. A device that it left live is left
    /// as it is: nothing is sent to stop or delete it.
    async fn end_after(
        &mut self,
        served: Result<(), DevError>,
        sending: Option<Sending>,
        command: CtrlOp,
    ) -> Result<(), DevError> {
        let failure = match served {
            Err(DevError::ServeFailed(failure)) => failure,
            // Told right before a send, by a queue of this handle or of
            // another: nothing is in flight. The own failure is the answer.
            Err(DevError::EarlierFailureTold { dev_id }) => {
                if let Some(sending) = sending {
                    sending.known();
                }
                let own = self.failures.borrow().clone();
                return Err(own.map_or(
                    DevError::EarlierFailureTold { dev_id },
                    DevError::ServeFailed,
                ));
            }
            served => {
                if let Some(sending) = sending {
                    match &served {
                        Err(DevError::Ctrl(CtrlError::Lost { .. }))
                        | Err(DevError::Ctrl(CtrlError::EndNotKnown { .. })) => {}
                        _ => sending.known(),
                    }
                }
                return served;
            }
        };
        // Also a queue that ended with no failure in the channel.
        if let Some(lock) = self.lock() {
            lock.note_answered_failure();
        }
        let end = self
            .ctrl
            .end_waiting_command(self.ctrl.limits.command_end)
            .await;
        // `NoneWaiting` after a send is a `SET_PARAMS` that was dropped in
        // flight: its end is not known.
        if matches!(end, CommandEnd::Failed(_) | CommandEnd::Live)
            && let Some(sending) = sending
        {
            sending.known();
        }
        Err(match end {
            CommandEnd::NoneWaiting | CommandEnd::Failed(_) => DevError::ServeFailed(failure),
            CommandEnd::NotKnown { state } => DevError::EndNotKnown { failure, state },
            CommandEnd::Live if command == CtrlOp::EndUserRecovery => {
                DevError::RecoveredAfterFailure(failure)
            }
            // Nothing is sent to stop or delete it.
            CommandEnd::Live => DevError::ServedAfterFailure { failure },
        })
    }

    /// The first failure of a queue of this handle: `None` until there is one,
    /// then that one for ever. A later failure is only logged. A receiver can
    /// be taken before [`Self::start`]. A queue that ends with `ENODEV` sets
    /// nothing, and the channel closes when every worker has ended.
    ///
    /// This crate ends no process and sends no command because of a failure.
    pub fn failures(&self) -> watch::Receiver<Option<ServeFailure>> {
        self.failures.clone()
    }

    /// The first act of each call that spawns the workers.
    fn check_not_spawned(&self) -> Result<(), DevError> {
        if self.unspawned.is_none() {
            return Err(DevError::WorkersSpawned);
        }
        Ok(())
    }

    /// The lock of the target, if it writes.
    fn lock(&self) -> Option<&'static ServerLock> {
        self.tgt.target().write_guard().lock()
    }

    /// Refuses to serve on a lock that an end which is not known has marked,
    /// or on which a queue failure was told.
    fn check_ends_known(&self) -> Result<(), DevError> {
        if let Some(refusal) = self.lock().and_then(ServerLock::serve_refusal) {
            return Err(DevError::refused_lock(refusal, self.ctrl.dev_info().dev_id));
        }
        Ok(())
    }

    /// Counts the first command of `start` or `resume` and then starts the
    /// workers, so a busy lock is refused with nothing spawned.
    fn spawn_counted(
        &mut self,
        lock: Option<&'static ServerLock>,
        dev_info: ublk_sys::ublksrv_ctrl_dev_info,
    ) -> Result<Sending, DevError> {
        let sending = Sending::first(lock, dev_info.dev_id)?;
        match self.spawn_workers(dev_info) {
            Ok(()) => Ok(sending),
            Err(error) => {
                sending.known();
                Err(error)
            }
        }
    }

    /// Starts the worker of each queue of the device of `dev_info` and keeps
    /// the receiver of each. An error leaves the workers spawned before it.
    fn spawn_workers(&mut self, dev_info: ublk_sys::ublksrv_ctrl_dev_info) -> Result<(), DevError> {
        let Some(failures) = self.unspawned.take() else {
            return Err(DevError::WorkersSpawned);
        };
        // From here a told failure keeps the lock from serving again.
        let lock = self.lock();
        if let Some(lock) = lock {
            lock.watch_failures(self.failures.clone());
        }
        // Only `wait_stop_and_close` takes it, and that is after a spawn.
        let Some(share) = self.cdev.clone() else {
            return Err(DevError::WorkersSpawned);
        };
        // One instant for the device: the waits for its queues do not add up.
        let setup_from = tokio::time::Instant::now();
        for qid in 0..dev_info.nr_hw_queues {
            let (done, result) = oneshot::channel();
            let cdev = Arc::clone(&share);
            let tgt = self.tgt.clone();
            let (mut report, call) =
                QueueReport::new(qid, failures.clone(), done, self.setup_limit, lock);
            report.not_known = Arc::clone(&self.ctrl.worker_not_known);
            report.setup_from = setup_from;
            if let Err(source) = self.workers.spawn(qid, dev_info, cdev, tgt, report) {
                let failure = ServeFailure {
                    qid,
                    tag: None,
                    kind: ServeFailureKind::Spawn,
                    cause: source.to_string(),
                };
                publish(&failures, lock, failure);
                return Err(DevError::SpawnWorker { qid, source });
            }
            call.succeeded();
            self.queues.push(Queue::Running(result));
        }
        Ok(())
    }

    /// Serve a device that [`UVMUblkDevBuilder::recover`] attached: start a
    /// worker for each queue, then send `END_USER_RECOVERY`. The kernel kept
    /// the parameters, and none are set.
    ///
    /// The driver answers `END_USER_RECOVERY` only after every slot of every
    /// queue has fetched, so the workers are spawned first. The call has no
    /// time limit of its own.
    ///
    /// A device with a flag that this crate did not ask for is
    /// [`DevError::UnaskedFlags`], with no worker spawned and no
    /// `END_USER_RECOVERY` sent, as at [`Self::start`].
    ///
    /// A handle spawns its workers once. After the first spawn, also one that
    /// failed, this and [`Self::start`] return [`DevError::WorkersSpawned`] and
    /// send nothing. An error after a worker was spawned leaves the workers
    /// that run: they end when another process stops the device, but not after
    /// [`DevError::ServeFailed`] (below).
    ///
    /// When a queue fails or ends before `END_USER_RECOVERY` has completed,
    /// this ends the command as [`Self::start`] does, and never stops or
    /// deletes the device: its disk is in use. It is
    /// [`DevError::ServeFailed`] when the command had no effect,
    /// [`DevError::RecoveredAfterFailure`] when it ended well, and
    /// [`DevError::EndNotKnown`] when no end came.
    ///
    /// Requests can be open then, and this crate does not answer them. End the
    /// process, and end the device from another one with
    /// [`end_device`](crate::end_device), which sends nothing while this
    /// process lives. Recovery gives the requests again only on a device
    /// with both `UBLK_F_USER_RECOVERY` and `UBLK_F_USER_RECOVERY_REISSUE`. A
    /// write that was in progress can still reach the file until the process
    /// has ended.
    ///
    /// The call blocks its thread while the workers are set up, for at most
    /// [`DevLimits::queue_setup`] for all the queues together, and no timer or
    /// task of that thread runs meanwhile. An async caller runs it on a
    /// blocking thread.
    ///
    /// `limit` is one time for the whole call: the reads of the device, the
    /// setup of the queues, each command, and what follows a queue that
    /// failed. Past it this is [`DevError::NotKnownAtLimit`]: the lock is
    /// marked and nothing more is sent. The runtime must have a timer.
    ///
    /// The limit ends the wait of this process. It takes no command back:
    /// `END_USER_RECOVERY` can still resume the device after the answer, and
    /// a command that waits in the kernel can keep the process from ending.
    #[tracing::instrument(skip_all, fields(dev_id = self.ctrl.dev_info().dev_id), err(Debug))]
    pub async fn resume(&mut self, limit: Duration) -> Result<(), DevError> {
        let deadline = deadline(limit);
        let (lock, dev_id) = (self.lock(), self.ctrl.dev_info().dev_id);
        let resumed = before(deadline, self.resume_by(deadline)).await;
        within(resumed, deadline, lock, dev_id, "resume")
    }

    async fn resume_by(&mut self, deadline: tokio::time::Instant) -> Result<(), DevError> {
        self.check_not_spawned()?;
        self.check_ends_known()?;
        let dev_id = self.ctrl.dev_info().dev_id;
        self.ctrl
            .get_dev_info()
            .await
            .map_err(|source| DevError::OwnerNotRead { dev_id, source })?;
        let dev_info = *self.ctrl.dev_info();
        if dev_info.state != ublk_sys::UBLK_S_DEV_QUIESCED as u16 {
            return Err(DevError::NotQuiesced {
                state: dev_info.state,
            });
        }
        check_flags(&dev_info)?;
        let dev_id = dev_info.dev_id;
        let owner = self.owner.ok_or(DevError::NoOwnerTag { dev_id })?;
        same_owner(&dev_info, owner)?;
        let lock = self.lock();
        self.setup_within(deadline);
        let sending = self.spawn_counted(lock, dev_info)?;
        let ctrl = &mut self.ctrl;
        let mut sent = false;
        let served = unless_a_queue_ends(&self.failures, &mut self.queues, async {
            may_send(lock, dev_info.dev_id, deadline)?;
            sent = true;
            ctrl.end_user_recovery_checked(|| may_send(lock, dev_info.dev_id, deadline))
                .await?;
            Ok::<(), DevError>(())
        })
        .await;
        let sending = sending.only_if(sent);
        self.end_after(served, sending, CtrlOp::EndUserRecovery)
            .await
    }

    pub fn target_name(&self) -> String {
        T::DEV_NAME.to_string()
    }

    pub fn device_path(&self) -> PathBuf {
        PathBuf::from(format!("/dev/ublkb{}", self.ctrl.dev_info().dev_id))
    }

    pub fn dev_id(&self) -> u32 {
        self.ctrl.dev_info().dev_id
    }

    /// Waits until a queue has ended that this has not given yet, and gives
    /// its number and how it ended, while the other queues go on. A queue that
    /// ended before the call is given at once. Each queue is given once: of
    /// two that end together, the second comes with the next call. `None` when
    /// every spawned queue was given, or when [`Self::wait_for_bg_tasks`] has
    /// taken the results.
    ///
    /// [`Self::failures`] tells the first failure sooner, also a panic of the
    /// target, which ends no queue. This gives how each queue ended.
    ///
    /// A failed slot or a slot job that panics ends its queue with `Ok`, with
    /// the slot in `failed` or counted in `panicked`; a queue that was not made
    /// ends with `Err`. Until the caller has stopped the device, an end is the
    /// moment to end the process.
    ///
    /// Requests can be open then, and this crate does not answer them. End the
    /// process, and end the device from another one with
    /// [`end_device`](crate::end_device), which sends nothing while this
    /// process lives. Recovery gives the requests again only on a device
    /// with both `UBLK_F_USER_RECOVERY` and `UBLK_F_USER_RECOVERY_REISSUE`. A
    /// write that was in progress can still reach the file until the process
    /// has ended.
    ///
    /// It has no time limit of its own. A wait that is dropped loses nothing.
    pub async fn next_queue_end(&mut self) -> Option<(u16, &Result<QueueEnd, QueueWorkError>)> {
        let qid = poll_fn(|cx| {
            let mut running = false;
            for (qid, queue) in (0u16..).zip(&mut self.queues) {
                running |= !queue.poll_end(cx);
                if matches!(queue, Queue::Ended(_, false)) {
                    return Poll::Ready(Some(qid));
                }
            }
            if running {
                Poll::Pending
            } else {
                Poll::Ready(None)
            }
        })
        .await?;
        match self.queues.get_mut(usize::from(qid))? {
            Queue::Ended(end, given) => {
                *given = true;
                Some((qid, end))
            }
            Queue::Running(_) => None,
        }
    }

    /// Waits for the workers that `start` or `resume` spawned and returns how
    /// each queue ended, in the order of the spawns.
    ///
    /// It has no time limit of its own: a worker whose target holds a request
    /// keeps it waiting, and the caller sets the limit. A wait that is dropped
    /// loses nothing: the results are given out only when no worker runs.
    pub async fn wait_for_bg_tasks(&mut self) -> Vec<Result<QueueEnd, QueueWorkError>> {
        poll_fn(|cx| {
            let mut running = false;
            for queue in &mut self.queues {
                running |= !queue.poll_end(cx);
            }
            if running {
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        })
        .await;
        std::mem::take(&mut self.queues)
            .into_iter()
            .filter_map(|queue| match queue {
                Queue::Ended(end, _) => Some(end),
                Queue::Running(_) => None,
            })
            .collect()
    }

    /// Waits until another process has stopped the device, then closes the
    /// share of `/dev/ublkcN` that this handle holds, and gives how each queue
    /// ended, as [`Self::wait_for_bg_tasks`] does. It sends nothing: a process
    /// that sends `STOP_DEV` to a device that it serves can hang for ever.
    ///
    /// The other process calls [`end_device`](crate::end_device). It deletes
    /// the device only when this process has ended, so drain and sync the
    /// target, call this, and exit.
    ///
    /// Past `limit` it is [`DevError::StillServed`], and it can be called
    /// again. When a queue of this handle fails, or a failure was told on the
    /// lock of the target before the call, it returns at once and closes
    /// nothing: [`DevError::ServeFailed`] or [`DevError::EarlierFailureTold`].
    /// End the process then. The runtime must have a timer.
    pub async fn wait_stop_and_close(
        &mut self,
        limit: Duration,
    ) -> Result<Vec<Result<QueueEnd, QueueWorkError>>, DevError> {
        let deadline = deadline(limit);
        let dev_id = self.ctrl.dev_info().dev_id;
        let own = self.failures.borrow().clone();
        if let Some(failure) = own {
            return Err(DevError::ServeFailed(failure));
        }
        if self.lock().is_some_and(ServerLock::failure_told) {
            return Err(DevError::EarlierFailureTold { dev_id });
        }
        let mut changes = self.failures.clone();
        let mut failed = pin!(async move {
            match changes.wait_for(Option::is_some).await {
                Ok(failure) => failure.clone(),
                Err(_) => None,
            }
        });
        // The channel closes when every worker has ended well.
        let mut closed = false;
        let ends = {
            let mut ends = pin!(self.wait_for_bg_tasks());
            let ended = poll_fn(|cx| {
                // First: a queue tells its failure before its end.
                if !closed && let Poll::Ready(failure) = failed.as_mut().poll(cx) {
                    if let Some(failure) = failure {
                        return Poll::Ready(Err(DevError::ServeFailed(failure)));
                    }
                    closed = true;
                }
                ends.as_mut().poll(cx).map(Ok)
            });
            timeout_at(deadline, ended)
                .await
                .map_err(|_| DevError::StillServed { dev_id })??
        };
        drop(self.cdev.take());
        Ok(ends)
    }

    /// Return the device target implementation
    pub fn target(&self) -> &Arc<T> {
        self.tgt.target()
    }
}

#[cfg(test)]
mod added_tests;
