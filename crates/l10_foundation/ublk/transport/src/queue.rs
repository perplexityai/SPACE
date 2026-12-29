// Ported from AgentENV storage/ublk/src/queue.rs L1-2 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/ublk/src/queue.rs L5-6 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/ublk/src/queue.rs L10-10 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/ublk/src/queue.rs L58-151 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/ublk/src/queue.rs L161-178 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/ublk/src/queue.rs L200-201 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/ublk/src/queue.rs L205-213 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/ublk/src/queue.rs L219-235 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/ublk/src/queue.rs L242-309 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
//! The original ublkqueue from libublk is not flexible for our use case,
//! we try to build our own.
//!
//! The queue of a ublk device: the descriptors that the driver writes for its
//! slots, and the two commands of a slot. The ring is a [`QueueRing`]; the one
//! on a ring of the kernel is in [`QueueThreads`](crate::QueueThreads).

use std::cell::Cell;
use std::ffi::c_void;
use std::future::Future;
use std::io;
use std::marker::PhantomData;
use std::num::NonZeroUsize;
use std::os::fd::AsFd;
use std::ptr::NonNull;

use nix::sys::mman::{MapFlags, ProtFlags, mmap, munmap};
use pplx_space_ublk_uapi as ublk_sys;

use crate::in_flight::command;
use crate::{IOBuffer, PortError};

pub use ring::QueueRing;

pub(crate) mod ring;
pub(crate) mod uring_ring;

/// Why there is no queue or no descriptor area.
#[derive(Debug, thiserror::Error)]
pub enum QueueError {
    #[error("queue depth {depth} is not 1 to {max}", max = ublk_sys::UBLK_MAX_QUEUE_DEPTH)]
    Depth { depth: usize },
    #[error("get system page size")]
    PageSize(#[source] nix::Error),
    #[error("get page size unsupported")]
    NoPageSize,
    #[error("mmap ublksrv_io_desc buffer of queue {queue_id}")]
    Mmap {
        queue_id: u16,
        #[source]
        source: nix::Error,
    },
}

/// Why a command of a slot gave no result.
#[derive(Debug, thiserror::Error)]
pub enum SlotError {
    /// Nothing was sent. The buffer is freed.
    #[error("the slot buffer has {len} bytes, the device can use {need}")]
    BufferTooShort { len: usize, need: usize },
    /// The kernel never had the command. The buffer is freed.
    #[error("the I/O command did not reach the kernel")]
    NotSent(#[source] io::Error),
    /// The kernel may have the command. The buffer is kept for ever.
    #[error("the completion of the I/O command did not come back")]
    CompletionLost,
}

impl From<PortError> for SlotError {
    fn from(error: PortError) -> Self {
        match error {
            PortError::NotSent(source) => Self::NotSent(source),
            PortError::CompletionLost => Self::CompletionLost,
        }
    }
}

/// Represent a hardware queue of the ublk device.
pub struct UVMUblkQueue<R: QueueRing> {
    dev_info: ublk_sys::ublksrv_ctrl_dev_info,
    queue_id: u16,
    ring: R,
    io_desc: UblkQueueIoDesc,
    /// The calls of the target that panicked on this queue.
    panics: Cell<usize>,
}

/// The io descriptor array for a queue
pub struct UblkQueueIoDesc {
    ptr: NonNull<ublk_sys::ublksrv_io_desc>,
    len: usize,
    mark: PhantomData<ublk_sys::ublksrv_io_desc>,
}

// SAFETY: the value owns a read-only mapping, which is not tied to a thread.
unsafe impl Send for UblkQueueIoDesc {}
// SAFETY: every access through `&self` is a volatile read of the mapping.
unsafe impl Sync for UblkQueueIoDesc {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UblkDescOperation {
    Read,
    Write,
    Flush,
    Discard,
    WriteSame,
    WriteZeroes,
    ZoneOpen,
    ZoneClose,
    ZoneFinish,
    ZoneAppend,
    ZoneResetAll,
    ZoneReset,
}

impl UblkDescOperation {
    /// The operation of a descriptor: the low 8 bits of its `op_flags`. The
    /// error is a number that has no operation.
    pub fn of(desc: &ublk_sys::ublksrv_io_desc) -> Result<Self, u32> {
        let op = desc.op_flags & 0xff;
        Self::try_from(op).map_err(|()| op)
    }
}

impl TryFrom<u32> for UblkDescOperation {
    type Error = ();

    fn try_from(value: u32) -> std::result::Result<Self, Self::Error> {
        match value {
            ublk_sys::UBLK_IO_OP_READ => Ok(Self::Read),
            ublk_sys::UBLK_IO_OP_WRITE => Ok(Self::Write),
            ublk_sys::UBLK_IO_OP_FLUSH => Ok(Self::Flush),
            ublk_sys::UBLK_IO_OP_DISCARD => Ok(Self::Discard),
            ublk_sys::UBLK_IO_OP_WRITE_SAME => Ok(Self::WriteSame),
            ublk_sys::UBLK_IO_OP_WRITE_ZEROES => Ok(Self::WriteZeroes),
            ublk_sys::UBLK_IO_OP_ZONE_OPEN => Ok(Self::ZoneOpen),
            ublk_sys::UBLK_IO_OP_ZONE_CLOSE => Ok(Self::ZoneClose),
            ublk_sys::UBLK_IO_OP_ZONE_FINISH => Ok(Self::ZoneFinish),
            ublk_sys::UBLK_IO_OP_ZONE_APPEND => Ok(Self::ZoneAppend),
            ublk_sys::UBLK_IO_OP_ZONE_RESET_ALL => Ok(Self::ZoneResetAll),
            ublk_sys::UBLK_IO_OP_ZONE_RESET => Ok(Self::ZoneReset),
            _ => Err(()),
        }
    }
}

impl UblkQueueIoDesc {
    /// Maps the descriptors of queue `queue_id` of the char device `cdev`,
    /// read-only.
    pub fn new(queue_id: u16, queue_depth: usize, cdev: impl AsFd) -> Result<Self, QueueError> {
        let depth = QueueError::Depth { depth: queue_depth };
        if queue_depth > ublk_sys::UBLK_MAX_QUEUE_DEPTH as usize {
            return Err(depth);
        }
        // Take the code from libublk:
        // Each queue will have at most UBLK_MAX_QUEUE_DEPTH io_dsec
        // use it to get the mmap offset of ublkc dev.
        let pgsize = nix::unistd::sysconf(nix::unistd::SysconfVar::PAGE_SIZE)
            .map_err(QueueError::PageSize)?
            .and_then(|size| usize::try_from(size).ok())
            .ok_or(QueueError::NoPageSize)?;
        let max_cmd_buf_sz = (ublk_sys::UBLK_MAX_QUEUE_DEPTH as usize)
            * std::mem::size_of::<ublk_sys::ublksrv_io_desc>();
        let max_cmd_buf_sz = max_cmd_buf_sz.next_multiple_of(pgsize) as libc::off_t;

        let desc_buf_sz = queue_depth * std::mem::size_of::<ublk_sys::ublksrv_io_desc>();

        let off = libc::off_t::from(ublk_sys::UBLKSRV_CMD_BUF_OFFSET)
            + libc::off_t::from(queue_id) * max_cmd_buf_sz;

        let Some(desc_buf_sz) = NonZeroUsize::new(desc_buf_sz) else {
            return Err(depth);
        };
        // SAFETY: a new mapping, at an address that the kernel picks.
        let io_desc_buf = unsafe {
            mmap(
                None,
                desc_buf_sz,
                ProtFlags::PROT_READ,
                MapFlags::MAP_SHARED | MapFlags::MAP_POPULATE,
                cdev,
                off,
            )
        }
        .map_err(|source| QueueError::Mmap { queue_id, source })?;
        Ok(Self {
            ptr: io_desc_buf.cast::<ublk_sys::ublksrv_io_desc>(),
            len: queue_depth,
            mark: PhantomData,
        })
    }

    /// A copy of the descriptor of `tag`, as the mapping has it now; `None`
    /// for a tag at or past the depth.
    pub fn io_desc(&self, tag: u16) -> Option<ublk_sys::ublksrv_io_desc> {
        let tag = usize::from(tag);
        if tag >= self.len {
            return None;
        }
        // SAFETY: the mapping holds `len` descriptors and `tag` is below that.
        let desc = unsafe { self.ptr.add(tag) };
        // SAFETY: `desc` is mapped and aligned, and every byte pattern is a
        // descriptor. The read is volatile because the kernel writes the
        // memory.
        Some(unsafe { desc.read_volatile() })
    }
}

impl Drop for UblkQueueIoDesc {
    fn drop(&mut self) {
        let len = self.len * std::mem::size_of::<ublk_sys::ublksrv_io_desc>();
        // SAFETY: the mapping of `new`, with its length; no reference into it
        // exists.
        unsafe {
            let _ = munmap(self.ptr.cast::<c_void>(), len);
        }
    }
}

impl<R: QueueRing> UVMUblkQueue<R> {
    /// The queue `queue_id` of the device of `dev_info`, whose char device is
    /// `cdev` and is also the one that `ring` holds.
    ///
    /// # Safety
    ///
    /// `dev_info.max_io_buf_bytes` is not below the value in the kernel's
    /// record of the device that `ring` sends its commands to. Take `dev_info`
    /// as `ADD_DEV` or `GET_DEV_INFO` returned it for that device, not the
    /// record that was asked for, because the kernel can lower the value. The
    /// kernel can copy that many bytes to or from a slot buffer, and the queue
    /// refuses a shorter buffer only by the value that it has here.
    ///
    /// A call needs `unsafe`:
    ///
    /// ```compile_fail,E0133
    /// use std::fs::File;
    /// use pplx_space_ublk_transport::{QueueRing, UVMUblkQueue};
    /// use pplx_space_ublk_uapi::ublksrv_ctrl_dev_info;
    /// fn make<R: QueueRing>(info: ublksrv_ctrl_dev_info, cdev: &File, ring: R) {
    ///     let _ = UVMUblkQueue::new(0, info, cdev, ring);
    /// }
    /// ```
    ///
    /// ```
    /// use std::fs::File;
    /// use pplx_space_ublk_transport::{QueueRing, UVMUblkQueue};
    /// use pplx_space_ublk_uapi::ublksrv_ctrl_dev_info;
    /// fn make<R: QueueRing>(info: ublksrv_ctrl_dev_info, cdev: &File, ring: R) {
    ///     // SAFETY: an example that is compiled and never runs.
    ///     let _ = unsafe { UVMUblkQueue::new(0, info, cdev, ring) };
    /// }
    /// ```
    pub unsafe fn new(
        queue_id: u16,
        dev_info: ublk_sys::ublksrv_ctrl_dev_info,
        cdev: impl AsFd,
        ring: R,
    ) -> Result<Self, QueueError> {
        let io_desc = UblkQueueIoDesc::new(queue_id, usize::from(dev_info.queue_depth), cdev)?;
        Ok(Self {
            dev_info,
            queue_id,
            ring,
            io_desc,
            panics: Cell::new(0),
        })
    }

    pub fn iodepth(&self) -> usize {
        usize::from(self.dev_info.queue_depth)
    }

    pub(crate) fn count_panic(&self) {
        self.panics.set(self.panics.get() + 1);
    }

    pub(crate) fn panics(&self) -> usize {
        self.panics.get()
    }

    /// The id of this queue.
    pub(crate) fn queue_id(&self) -> u16 {
        self.queue_id
    }

    /// The largest request of the device: the size of a slot's buffer.
    pub(crate) fn max_io_buf_bytes(&self) -> u32 {
        self.dev_info.max_io_buf_bytes
    }

    /// Send the UBLK IO command to ublkdrv
    /// - `cmd_op`: e.g., UBLK_U_IO_COMMIT_AND_FETCH_REQ or UBLK_U_IO_FETCH_REQ.
    /// - `tag` and `result`: the info of the result of previous completion.
    /// - `buf`: the buffer for next data.
    fn send_io_cmd(
        &self,
        cmd_op: u32,
        tag: u16,
        result: i32,
        buf: IOBuffer,
    ) -> impl Future<Output = Result<(i32, IOBuffer), SlotError>> + Send {
        let len = buf.len();
        let need = self.max_io_buf_bytes() as usize;
        // A buffer that is too short is dropped here, with the closure.
        let sent = (len >= need).then(move || {
            let addr = match &buf {
                IOBuffer::User(user_buf) => user_buf.as_ptr().expose_provenance() as u64,
            };
            let cmd = encode(ublk_sys::ublksrv_io_cmd {
                q_id: self.queue_id,
                tag,
                result,
                addr,
            });
            command(buf, (), move |done| {
                // SAFETY: `cmd` names `buf` and no other memory, and `buf` has
                // at least the bytes that the kernel can copy (see `new`).
                // `done` holds `buf` until it runs, and leaks it when it is
                // dropped without a call. The caller gave `buf` away.
                unsafe { self.ring.send_io_cmd(cmd_op, cmd, done) }
            })
        });
        async move {
            match sent {
                Some(completion) => completion.await.map_err(SlotError::from),
                None => Err(SlotError::BufferTooShort { len, need }),
            }
        }
    }

    /// Setup the IO environment for depth at `tag`, fetch for the first request
    /// (i.e., send UBLK_U_IO_FETCH_REQ).
    /// - `tag`: a slot within the the queue (corresponding to the depth).
    /// - `buf`: the IO buffer used for next fetched IO rquest.
    ///
    /// The command is sent in this call. The buffer belongs to it until its
    /// completion, and comes back with the result: the kernel writes the data
    /// of a write request into it before the completion. A future that is
    /// dropped leaves the buffer with the command, which frees it at the
    /// completion.
    pub fn prep_slot(
        &self,
        tag: u16,
        buf: IOBuffer,
    ) -> impl Future<Output = Result<(i32, IOBuffer), SlotError>> + Send {
        tracing::debug!(
            queue_id = self.queue_id,
            tag,
            "prep_slot send FETCH_REQ cmd"
        );
        self.send_io_cmd(ublk_sys::UBLK_U_IO_FETCH_REQ, tag, 0, buf)
    }

    /// Complete the previous request at `tag` and start to wait for next one.
    /// This should be used after handle the IO request at slot `tag`.
    /// - `tag`: a slot within the the queue (corresponding to the depth).
    /// - `buf`: the IO buffer, which contains the completed data and will be used for next fetched IO request.
    /// - `result`: the result of the previous completed IO request.
    ///
    /// The kernel copies the data of a read request from `buf`, the buffer of
    /// this command. A `result` above the size of the request is the caller's
    /// error: the kernel warns (`WARN_ON_ONCE`) and copies no more than the
    /// request holds. This method does not check it.
    ///
    /// The buffer goes and comes back as in [`prep_slot`](Self::prep_slot).
    pub fn submit_and_fetch_for_slot(
        &self,
        tag: u16,
        buf: IOBuffer,
        result: i32,
    ) -> impl Future<Output = Result<(i32, IOBuffer), SlotError>> + Send {
        self.send_io_cmd(ublk_sys::UBLK_U_IO_COMMIT_AND_FETCH_REQ, tag, result, buf)
    }

    pub fn io_desc(&self, tag: u16) -> Option<ublk_sys::ublksrv_io_desc> {
        self.io_desc.io_desc(tag)
    }
}

const _: () = assert!(std::mem::size_of::<ublk_sys::ublksrv_io_cmd>() == 16);

/// The command area of `io_cmd`: its fields in their order, with no padding.
fn encode(io_cmd: ublk_sys::ublksrv_io_cmd) -> [u8; 16] {
    let [q0, q1] = io_cmd.q_id.to_ne_bytes();
    let [t0, t1] = io_cmd.tag.to_ne_bytes();
    let [r0, r1, r2, r3] = io_cmd.result.to_ne_bytes();
    let [a0, a1, a2, a3, a4, a5, a6, a7] = io_cmd.addr.to_ne_bytes();
    [
        q0, q1, t0, t1, r0, r1, r2, r3, a0, a1, a2, a3, a4, a5, a6, a7,
    ]
}
