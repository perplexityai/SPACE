// Ported from AgentENV storage/ublk/src/dev.rs L183-187 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/ublk/src/dev.rs L238-248 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/ublk/src/dev.rs L252-271 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/ublk/src/dev.rs L338-369 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
//! The job of one slot of a queue: fetch a request, give it to the target,
//! commit its result and fetch the next one. And the jobs of all slots of one
//! queue.

use std::any::Any;
use std::future::{Future, poll_fn};
use std::io;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::pin;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Poll;

use tokio::sync::mpsc;
use tokio::task::{JoinSet, LocalSet};

use pplx_space_ublk_uapi as ublk_sys;

use crate::errno::errno_of;
use crate::failure::{chain, kind_of};
use crate::flush::{FlushGate, Turn};
use crate::{
    IOBuffer, IoBufferError, QueueRing, ServeFailureKind, SlotError, UVMUblkQueue, UVMUblkTarget,
    UblkDescOperation, UserBuffer,
};

/// Why the job of a slot ended, when not because the device went away.
#[derive(Debug, thiserror::Error)]
pub enum SlotTaskError {
    #[error("allocate the buffer of slot {tag}")]
    Buffer {
        tag: u16,
        #[source]
        source: IoBufferError,
    },
    #[error("command of slot {tag}")]
    Slot {
        tag: u16,
        #[source]
        source: SlotError,
    },
    #[error("fetch for slot {tag}")]
    Fetch {
        tag: u16,
        #[source]
        source: io::Error,
    },
    #[error("commit and fetch for slot {tag}")]
    Commit {
        tag: u16,
        #[source]
        source: io::Error,
    },
    #[error("no io descriptor at slot {tag}")]
    NoDescriptor { tag: u16 },
}

/// The target of one device, as its queues share it. A clone shares the
/// target, the record of a panic and what is known of the flushes.
pub struct DeviceTarget<T> {
    tgt: Arc<T>,
    panicked: Arc<AtomicBool>,
    flushes: Arc<FlushGate>,
}

impl<T> From<Arc<T>> for DeviceTarget<T> {
    fn from(tgt: Arc<T>) -> Self {
        Self {
            tgt,
            panicked: Arc::default(),
            flushes: Arc::default(),
        }
    }
}

impl<T> Clone for DeviceTarget<T> {
    fn clone(&self) -> Self {
        Self {
            tgt: Arc::clone(&self.tgt),
            panicked: Arc::clone(&self.panicked),
            flushes: Arc::clone(&self.flushes),
        }
    }
}

/// Records a panic while the unwind passes it, not after the whole call has
/// unwound: another queue must not answer a request as done meanwhile.
struct MarkOnUnwind<'a>(&'a AtomicBool);

impl Drop for MarkOnUnwind<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0.store(true, Ordering::SeqCst);
        }
    }
}

impl<T: UVMUblkTarget> DeviceTarget<T> {
    pub(crate) fn target(&self) -> &Arc<T> {
        &self.tgt
    }

    /// [`Self::result_of_call`] under the rule of the flushes. A read is
    /// always given to the target. A write to a write file that failed counts
    /// as a failed flush. After a flush that failed, each other request is
    /// `EIO` with no call of the target. A flush calls the target only when no
    /// other flush of the device runs, and else takes the answer of the next
    /// one. No error of this rule is returned before the flush hook of the
    /// lock ended or was late.
    async fn answer(
        &self,
        qid: u16,
        tag: u16,
        io_desc: ublk_sys::ublksrv_io_desc,
        buf: &mut IOBuffer,
    ) -> (i32, Option<String>) {
        let op = UblkDescOperation::of(&io_desc);
        if matches!(op, Ok(UblkDescOperation::Read)) {
            let (result, panic, refused) = self.result_of_call(qid, tag, io_desc, buf).await;
            log_refused(qid, tag, &io_desc, refused);
            return (result, panic);
        }
        // Read before a call of the target, which can panic.
        let lock = self.tgt.write_guard().lock();
        let turn = if self.flushes.failed() {
            Some(Turn::Failed)
        } else if matches!(op, Ok(UblkDescOperation::Flush)) {
            Some(self.flushes.turn(lock).await)
        } else {
            None
        };
        let (result, panic, refused) = match turn {
            None => {
                let answer = self.result_of_call(qid, tag, io_desc, buf).await;
                // With no lock there is no write file to lose a write of.
                if lock.is_some() && lost_write(op, answer.0) {
                    self.flushes.fail(lock);
                }
                answer
            }
            Some(Turn::Run(running)) => {
                let answer = self.result_of_call(qid, tag, io_desc, buf).await;
                running.end(answer.0 >= 0);
                answer
            }
            Some(Turn::Done) if !self.panicked.load(Ordering::SeqCst) => (0, None, None),
            Some(Turn::Done | Turn::Failed) => (-libc::EIO, None, None),
        };
        // After the failed flush is recorded: a subscriber can block.
        log_refused(qid, tag, &io_desc, refused);
        if result < 0
            && let Some(lock) = lock
        {
            lock.flush_hook_over().await;
        }
        (result, panic)
    }

    /// The result to commit for one request, and the message of the panic if
    /// the target panicked in this call. A write or a flush that failed is
    /// `EIO`, whatever number the target gave, and so is a read or a write of
    /// another size than asked. Last, the number of the target when it was
    /// [`refused`], for [`log_refused`].
    async fn result_of_call(
        &self,
        qid: u16,
        tag: u16,
        io_desc: ublk_sys::ublksrv_io_desc,
        buf: &mut IOBuffer,
    ) -> (i32, Option<String>, Option<i32>) {
        if self.panicked.load(Ordering::SeqCst) {
            return (-libc::EIO, None, None);
        }
        let mut call = pin!(async {
            // For a panic in the call that makes the future.
            let _made = MarkOnUnwind(&self.panicked);
            let mut request = pin!(self.tgt.handle_io_request(qid, tag, io_desc, buf));
            // Declared after the future of the target, so dropped before it.
            let _polled = MarkOnUnwind(&self.panicked);
            request.as_mut().await
        });
        let done = poll_fn(
            |cx| match catch_unwind(AssertUnwindSafe(|| call.as_mut().poll(cx))) {
                Ok(poll) => poll.map(Ok),
                Err(panic) => Poll::Ready(Err(message_of(panic.as_ref()).to_owned())),
            },
        )
        .await;
        match done {
            // A panic elsewhere while this call ran: its success is not trusted.
            Ok(_) if self.panicked.load(Ordering::SeqCst) => (-libc::EIO, None, None),
            Ok(result) if refused(&io_desc, result) => (-libc::EIO, None, Some(result)),
            Ok(result) => (result, None, None),
            Err(message) => {
                self.panicked.store(true, Ordering::SeqCst);
                let message = format!("the target panicked: {message}");
                (-libc::EIO, Some(message), None)
            }
        }
    }
}

/// Whether the committed `result` leaves data of a write not stored. A
/// write-zeroes or a write-same that is not supported changed nothing. A
/// discard stores no data.
fn lost_write(op: Result<UblkDescOperation, u32>, result: i32) -> bool {
    result < 0
        && match op {
            Ok(UblkDescOperation::Write) => true,
            Ok(UblkDescOperation::WriteZeroes | UblkDescOperation::WriteSame) => {
                result != -libc::EOPNOTSUPP
            }
            _ => false,
        }
}

/// Whether the kernel gets `EIO` and not the result of the target. Some
/// numbers have a meaning of their own to the block layer and to a filesystem,
/// as `EOPNOTSUPP` for "not supported": a write or a flush that did not succeed
/// must be seen as an I/O error. A read or a write succeeded only with exactly
/// the bytes of its request: with another count the rest could be lost with no
/// error. Flags, as FUA, do not change the operation.
fn refused(io_desc: &ublk_sys::ublksrv_io_desc, result: i32) -> bool {
    let asked = u64::from(io_desc.nr_sectors) << 9;
    match UblkDescOperation::of(io_desc) {
        Ok(UblkDescOperation::Read | UblkDescOperation::Write)
            if u64::try_from(result).is_ok_and(|done| done != asked) =>
        {
            true
        }
        Ok(UblkDescOperation::Write | UblkDescOperation::Flush) => result < 0,
        _ => false,
    }
}

/// Logs the result of the target that was [`refused`], if one was.
fn log_refused(qid: u16, tag: u16, io_desc: &ublk_sys::ublksrv_io_desc, refused: Option<i32>) {
    let (Some(result), Ok(op)) = (refused, UblkDescOperation::of(io_desc)) else {
        return;
    };
    // A count that was refused is not below zero, a failure is.
    if result >= 0 {
        let asked = u64::from(io_desc.nr_sectors) << 9;
        tracing::error!(
            qid,
            tag,
            ?op,
            result,
            asked,
            "the target did another number of bytes: answered with EIO"
        );
    } else {
        tracing::error!(
            qid,
            tag,
            ?op,
            result,
            "the target failed the request: answered with EIO"
        );
    }
}

/// The message of a panic, when it is text.
fn message_of(panic: &(dyn Any + Send)) -> &str {
    panic
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| panic.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("no message")
}

/// The job for each slot within the queue.
/// - `tag`: a slot id within the the queue (corresponding to the depth).
///
/// Returns `Ok` when a command completes with `ENODEV`: the device goes away.
///
/// A target that panics does not end the job. The request is answered with
/// `EIO`, and from then on each request of each slot of each queue that shares
/// the [`DeviceTarget`] is answered with `EIO` with no call of the target. A
/// call that ends after the panic is answered with `EIO` too. This needs a
/// build that unwinds on a panic.
async fn slot_job<R: QueueRing, T: UVMUblkTarget>(
    queue: Rc<UVMUblkQueue<R>>,
    tag: u16,
    tgt: DeviceTarget<T>,
    panics: Option<mpsc::UnboundedSender<(u16, String)>>,
) -> Result<(), SlotTaskError> {
    let slot = |source| SlotTaskError::Slot { tag, source };
    let qid = queue.queue_id();
    // Page-align slot buffers so O_DIRECT backend writes never split a
    // 4 KiB request across two physical host pages.
    let buf = UserBuffer::new(queue.max_io_buf_bytes() as usize, 4096)
        .map_err(|source| SlotTaskError::Buffer { tag, source })?;
    let (res, mut buf) = queue
        .prep_slot(tag, IOBuffer::User(buf))
        .await
        .map_err(slot)?;
    if res == -libc::ENODEV {
        return Ok(());
    }
    if res < 0 {
        let source = io::Error::from_raw_os_error(errno_of(res));
        return Err(SlotTaskError::Fetch { tag, source });
    }

    loop {
        let io_desc = queue
            .io_desc(tag)
            .ok_or(SlotTaskError::NoDescriptor { tag })?;
        let (result, panic) = tgt.answer(qid, tag, io_desc, &mut buf).await;
        if let Some(message) = panic {
            queue.count_panic();
            if let Some(panics) = &panics {
                // The receiver is gone when the queue has ended.
                drop(panics.send((tag, message)));
            }
        }
        let (res, back) = queue
            .submit_and_fetch_for_slot(tag, buf, result)
            .await
            .map_err(slot)?;
        buf = back;
        // FIXME: should we handle EINTR?
        if res == -libc::ENODEV {
            return Ok(());
        }
        if res < 0 {
            let source = io::Error::from_raw_os_error(errno_of(res));
            return Err(SlotTaskError::Commit { tag, source });
        }
    }
}

/// How the slots of a queue ended.
#[derive(Debug)]
pub struct QueueEnd {
    /// The number of slots that had a task.
    pub slots: usize,
    /// The slot that ended with an error, which ended the queue.
    pub failed: Vec<(u16, SlotTaskError)>,
    /// The number of panics of the target and of slot tasks. The first panic
    /// of a slot task ends the queue.
    pub panicked: usize,
}

/// Runs the job of each slot of `queue` on a [`LocalSet`] of its own, and
/// returns when all have ended, or at the first that ends with an error or
/// panics: it drops the jobs of the others then. `START_DEV` waits for the
/// fetch of every slot, so the end of the queue is what tells the handle of a
/// lost one. It needs a tokio runtime, and the thread that polls it serves the
/// queue.
///
/// A queue that ends early drops the calls of the target that are in progress,
/// also a waiting sync. Requests can be open then, and this crate does not
/// answer them. So they are never told as done. End the process: a stop of
/// the device waits for them, and only that ends the wait. Recovery
/// gives the requests again only on a device with both `UBLK_F_USER_RECOVERY`
/// and `UBLK_F_USER_RECOVERY_REISSUE`. A write that was in progress can still
/// reach the file until the process has ended.
pub async fn run_slots<R: QueueRing, T: UVMUblkTarget>(
    queue: UVMUblkQueue<R>,
    tgt: impl Into<DeviceTarget<T>>,
) -> QueueEnd {
    serve_slots(queue, tgt, |_, _, _| {}).await
}

/// [`run_slots`], which gives `failed` each failed slot when its job ends and
/// each panic of the target when it happens.
pub(crate) async fn serve_slots<R: QueueRing, T: UVMUblkTarget>(
    queue: UVMUblkQueue<R>,
    tgt: impl Into<DeviceTarget<T>>,
    failed: impl Fn(u16, ServeFailureKind, String),
) -> QueueEnd {
    let tgt = tgt.into();
    let qid = queue.queue_id();
    let queue = Rc::new(queue);
    let local_set = LocalSet::new();
    local_set
        .run_until(async move {
            let mut join_set = JoinSet::new();
            let (panics, mut panicked) = mpsc::unbounded_channel();
            // A panic gives the id of its task and no tag.
            let mut tasks = Vec::new();
            for tag in (0u16..).take(queue.iodepth()) {
                let tgt = tgt.clone();
                let queue = Rc::clone(&queue);
                let panics = panics.clone();
                let task = join_set.spawn_local(async move {
                    let res = slot_job(queue, tag, tgt, Some(panics)).await;
                    (tag, res)
                });
                tasks.push((task.id(), tag));
            }
            let mut end = QueueEnd {
                slots: join_set.len(),
                failed: Vec::new(),
                panicked: 0,
            };
            drop(panics);
            loop {
                let next = poll_fn(|cx| {
                    if let Poll::Ready(Some((tag, message))) = panicked.poll_recv(cx) {
                        failed(tag, ServeFailureKind::Panic, message);
                        // After `failed`: a subscriber can block.
                        tracing::error!(
                            qid,
                            tag,
                            "the target panicked: the device fails each request"
                        );
                    }
                    join_set.poll_join_next(cx)
                });
                let Some(res) = next.await else { break };
                match res {
                    Ok((_, Ok(()))) => {}
                    // Any other end than ENODEV loses the slot.
                    Ok((tag, Err(err))) => {
                        failed(tag, kind_of(&err), chain(&err));
                        tracing::error!(qid, tag, ?err, "ublk queue slot failed");
                        end.failed.push((tag, err));
                        break;
                    }
                    Err(err) => {
                        if let Some((_, tag)) = tasks.iter().find(|(id, _)| *id == err.id()) {
                            failed(*tag, ServeFailureKind::Panic, err.to_string());
                        }
                        tracing::error!(qid, ?err, "join slot_task failed");
                        end.panicked += 1;
                        break;
                    }
                }
            }
            end.panicked += queue.panics();
            end
        })
        .await
}
