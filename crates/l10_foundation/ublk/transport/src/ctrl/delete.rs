// Ported from AgentENV storage/ublk/src/lib.rs L34-56 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
//! The delete of a device that was added and never started.
//!
//! Every other device is stopped and deleted by
//! [`end_device`](crate::end_device), from another process than its server.

use std::fs::File;
use std::num::NonZeroU64;
use std::time::Duration;

use tokio::time::error::Elapsed;
use tokio::time::{Instant, sleep, timeout_at};

use super::{CtrlError, CtrlOp, CtrlPort, UVMUblkCtrl};
use crate::end_device::{is_dead, is_taken};
use crate::server_lock::ServerLock;

/// The pause between two reads of a device that someone still holds.
const HELD_PAUSE: Duration = Duration::from_millis(20);

/// The claim of the volume, which [`end_device`](crate::end_device) takes too.
/// It is let go on drop, and stays with this process while a command of this
/// call has no known end.
struct Claim {
    /// None for a lock that has no claim file.
    file: Option<&'static File>,
    out: bool,
}

impl Claim {
    /// Takes the claim by `deadline`, or says that it was not got.
    async fn take(lock: Option<&'static ServerLock>, deadline: Instant) -> Option<Self> {
        let file = lock.and_then(ServerLock::claim_file);
        if let Some(file) = file {
            loop {
                match is_taken(file) {
                    Ok(true) => break,
                    Ok(false) if Instant::now() < deadline => {}
                    Ok(false) => return None,
                    Err(error) => {
                        tracing::error!(%error, "the claim of the volume was not taken");
                        return None;
                    }
                }
                let left = deadline.saturating_duration_since(Instant::now());
                sleep(HELD_PAUSE.min(left)).await;
            }
        }
        Some(Self { file, out: false })
    }

    /// Sends one command and waits for its end until `deadline`. Also a future
    /// that is dropped here leaves the command out.
    async fn send<T>(
        &mut self,
        deadline: Instant,
        command: impl Future<Output = Result<T, CtrlError>>,
    ) -> Result<Result<T, CtrlError>, Elapsed> {
        self.out = true;
        let ended = timeout_at(deadline, command).await;
        self.out = matches!(
            ended,
            Err(_) | Ok(Err(CtrlError::Lost { .. } | CtrlError::EndNotKnown { .. }))
        );
        ended
    }
}

impl Drop for Claim {
    fn drop(&mut self) {
        // The lock holds this file open for good, so only this lets go.
        if let Some(file) = self.file
            && !self.out
            && let Err(error) = file.unlock()
        {
            tracing::error!(%error, "the claim stays until this process ends");
        }
    }
}

/// What a delete that sent nothing wrong knows of the device.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub(crate) enum Deleted {
    /// No device of this owner is at the number.
    Gone,
    /// The driver accepted the delete, and the number is not free.
    StillHeld,
    /// A step did not end by the deadline, its end was lost, or the device is
    /// not dead. The lock is marked and nothing more was sent.
    NotKnown,
}

/// The instant at which `limit` ends. One that the clock cannot hold is taken
/// as 30 years.
pub(crate) fn deadline(limit: Duration) -> Instant {
    let now = Instant::now();
    now.checked_add(limit)
        .unwrap_or_else(|| now + Duration::from_secs(30 * 365 * 24 * 3600))
}

/// Marks the lock for good and says [`Deleted::NotKnown`].
pub(crate) fn not_known(
    lock: Option<&'static ServerLock>,
    dev_id: u32,
    step: &'static str,
) -> Deleted {
    if let Some(lock) = lock {
        lock.mark_end_not_known();
    }
    tracing::error!(dev_id, step, "the end of a step is not known");
    Deleted::NotKnown
}

/// The delete of a device that this call added and did not start: the owner
/// tag and the state, `DEL_DEV_ASYNC`, and then reads until the device is not
/// there, within `limit`. The build that calls it is the only one on its lock.
/// It holds the claim from before the first read, so no
/// [`end_device`](crate::end_device) sends beside it. A claim that is not got
/// in time is [`Deleted::NotKnown`], and nothing is sent.
pub(crate) async fn delete_unstarted<P: CtrlPort>(
    ctrl: &mut UVMUblkCtrl<P>,
    owner: NonZeroU64,
    lock: Option<&'static ServerLock>,
    limit: Duration,
) -> Result<Deleted, CtrlError> {
    let marked = || lock.is_some_and(ServerLock::is_end_not_known);
    if marked() {
        return Ok(Deleted::NotKnown);
    }
    let deadline = deadline(limit);
    let dev_id = ctrl.dev_info().dev_id;
    let Some(mut claim) = Claim::take(lock, deadline).await else {
        return Ok(not_known(lock, dev_id, "claim"));
    };
    match claim.send(deadline, ctrl.read_device()).await {
        // The read just before the delete says that no start took effect. In
        // any other state only another process may stop the device.
        Ok(Ok(Some(info))) if info.ublksrv_flags == owner.get() => {
            if !is_dead(&info) {
                return Ok(not_known(lock, dev_id, "state"));
            }
        }
        Ok(Ok(Some(info))) if info.ublksrv_flags != 0 => return Ok(Deleted::Gone),
        Ok(Ok(None)) => return Ok(Deleted::Gone),
        Ok(Err(error @ CtrlError::NoDevice { .. })) => return Err(error),
        Ok(_) | Err(_) => return Ok(not_known(lock, dev_id, "owner")),
    }
    if Instant::now() >= deadline {
        return Ok(not_known(lock, dev_id, "delete"));
    }
    // Asked right before the send.
    if marked() {
        return Ok(Deleted::NotKnown);
    }
    if lock.is_some_and(ServerLock::failure_told) {
        return Err(CtrlError::ServeFailureTold { op: CtrlOp::DelDev });
    }
    let count = lock.map(ServerLock::pending_end);
    let deleted = match claim.send(deadline, ctrl.del_dev_async()).await {
        Err(_) | Ok(Err(CtrlError::Lost { .. })) => {
            return Ok(not_known(lock, dev_id, "delete"));
        }
        Ok(deleted) => deleted,
    };
    if !matches!(deleted, Err(CtrlError::EndNotKnown { .. }))
        && let Some(count) = count
    {
        count.known();
    }
    match deleted {
        Ok(()) => {}
        Err(error) if is_no_device(&error) => return Ok(Deleted::Gone),
        Err(error) => return Err(error),
    }
    loop {
        match claim.send(deadline, ctrl.read_device()).await {
            Ok(Ok(Some(info))) if info.ublksrv_flags == owner.get() => {}
            Ok(Ok(_)) => return Ok(Deleted::Gone),
            // Also a read that did not answer: it is still in flight.
            Ok(Err(_)) | Err(_) => {
                return Ok(not_known(lock, dev_id, "read after the delete"));
            }
        }
        // No read is sent that cannot have an answer in time.
        let left = deadline.saturating_duration_since(Instant::now());
        sleep(HELD_PAUSE.min(left)).await;
        if left <= HELD_PAUSE {
            return Ok(Deleted::StillHeld);
        }
    }
}

/// The kernel answered that there is no device. A command that was not sent
/// says nothing about one.
fn is_no_device(error: &CtrlError) -> bool {
    matches!(error, CtrlError::Request { .. }) && error.errno() == Some(libc::ENODEV)
}
