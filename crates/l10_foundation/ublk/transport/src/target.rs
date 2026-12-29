// Ported from AgentENV storage/ublk/src/dev.rs L541-542 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/ublk/src/dev.rs L555-556 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/ublk/src/dev.rs L558-560 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/ublk/src/dev.rs L562-567 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/ublk/src/dev.rs L570-571 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/ublk/src/impls/overlaybd_target.rs L19-20 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/ublk/src/impls/overlaybd_target.rs L176-182 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/ublk/src/impls/overlaybd_target.rs L265-290 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/ublk/src/impls/overlaybd_target.rs L303-305 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
//! What a ublk device serves: the target of its requests, the range of bytes
//! of a request, and the basic parameters of a block device.

use std::future::Future;

use pplx_space_ublk_uapi as ublk_sys;

use crate::{IOBuffer, ServerLock};

/// The logical and the physical block of every device of this crate have
/// `1 << BLOCK_SHIFT` bytes, and so do its smallest and its best I/O.
pub const BLOCK_SHIFT: u8 = 12;

/// The unit of every sector number of a request and of the parameters.
pub(crate) const SECTOR: u64 = 512;

/// The sectors of one block.
const BLOCK_SECTORS: u64 = 1 << (BLOCK_SHIFT - 9);

/// The byte offset and the byte length of a request on a disk of
/// `dev_sectors` sectors, for a buffer of `capacity` bytes.
///
/// The error is the errno, a positive number: `EINVAL` for a request that is
/// not of whole blocks, that does not lie in the disk or that is longer than
/// the buffer.
pub fn request_range(
    desc: &ublk_sys::ublksrv_io_desc,
    dev_sectors: u64,
    capacity: usize,
) -> Result<(u64, usize), i32> {
    let start = desc.start_sector;
    let count = u64::from(desc.nr_sectors);
    if !start.is_multiple_of(BLOCK_SECTORS) || !count.is_multiple_of(BLOCK_SECTORS) {
        return Err(libc::EINVAL);
    }
    start
        .checked_add(count)
        .filter(|end| *end <= dev_sectors)
        .ok_or(libc::EINVAL)?;
    let offset = start.checked_mul(SECTOR);
    let len = count
        .checked_mul(SECTOR)
        .and_then(|len| usize::try_from(len).ok())
        .filter(|len| *len <= capacity);
    offset.zip(len).ok_or(libc::EINVAL)
}

/// What keeps a second server off the write file of a target.
#[derive(Debug, Clone, Copy)]
pub enum WriteGuard {
    /// The target writes, and only to [`ServerLock::write_file`] of this lock.
    Lock(&'static ServerLock),
    /// The target never writes.
    ReadOnly,
}

impl WriteGuard {
    pub fn is_read_only(self) -> bool {
        matches!(self, Self::ReadOnly)
    }

    /// The lock of a target that writes.
    pub(crate) fn lock(self) -> Option<&'static ServerLock> {
        match self {
            Self::Lock(lock) => Some(lock),
            Self::ReadOnly => None,
        }
    }
}

/// How a target writes. A target answers for itself: the compiler cannot
/// check it, and this crate trusts the answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteMethod {
    /// It never writes.
    NoWrites,
    /// Blocking system calls: no write is left to the kernel when the thread
    /// that made it is gone.
    SystemCall,
    /// `io_uring`, or any other write that the kernel can finish after the
    /// thread that asked for it is gone. `build` and `recover` refuse it
    /// ([`DevError::IoUringWrites`](crate::DevError::IoUringWrites)): the
    /// lock of the write file can be free while such a write still changes the file (not
    /// run). Before it is allowed there must be a lock on the open write file,
    /// or a proof that the ring has no write in flight before that lock
    /// goes.
    IoUring,
}

pub trait UVMUblkTarget: Send + Sync + 'static {
    const DEV_NAME: &'static str;

    /// The guard of the write file. The compiler cannot check the answer of a
    /// target of another crate.
    fn write_guard(&self) -> WriteGuard;

    /// How the target writes. It has no default.
    fn write_method(&self) -> WriteMethod;

    /// Return the ublk dev params. This will be send to ublkdrv (UBLK_U_CMD_SET_PARAMS).
    fn ublk_dev_params(&self, dev_info: &ublk_sys::ublksrv_ctrl_dev_info) -> ublk_sys::ublk_params;

    /// Handle the request, return the result: the bytes that are done, or a
    /// negative errno.
    ///
    /// A read or a write succeeds only with exactly the bytes of the request,
    /// `nr_sectors` times 512: any other count, also 0, is answered with `EIO`.
    /// A flush, a discard and a write-zeroes have no such count: return 0.
    /// Since multiple queue and slot within each queue, will call this method concurrently,
    /// we can only get `&self` here.
    ///
    /// The future runs on the thread of the queue and need not be `Send`.
    fn handle_io_request(
        &self,
        qid: u16,
        tag: u16,
        io_desc: ublk_sys::ublksrv_io_desc,
        buf: &mut IOBuffer,
    ) -> impl Future<Output = i32>;
}

/// The parameters of a block device of `dev_sectors` sectors of 512 bytes with
/// blocks of 4096 bytes ([`BLOCK_SHIFT`]), whose requests have at most
/// `max_io_buf_bytes` bytes. Only the basic group is set.
pub fn basic_params(
    dev_sectors: u64,
    max_io_buf_bytes: u32,
    read_only: bool,
    volatile_cache: bool,
) -> ublk_sys::ublk_params {
    let mut attrs = 0;
    if read_only {
        attrs |= ublk_sys::UBLK_ATTR_READ_ONLY;
    }
    if volatile_cache {
        attrs |= ublk_sys::UBLK_ATTR_VOLATILE_CACHE;
    }
    ublk_sys::ublk_params {
        types: ublk_sys::UBLK_PARAM_TYPE_BASIC,
        len: size_of::<ublk_sys::ublk_params>() as u32,
        basic: ublk_sys::ublk_param_basic {
            attrs,
            logical_bs_shift: BLOCK_SHIFT,
            physical_bs_shift: BLOCK_SHIFT,
            io_min_shift: BLOCK_SHIFT,
            io_opt_shift: BLOCK_SHIFT,
            // In sectors of 512 bytes, whatever the block size is.
            max_sectors: max_io_buf_bytes / 512,
            dev_sectors,
            ..Default::default()
        },
        ..Default::default()
    }
}
