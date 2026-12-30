//! The ring of a queue. Not from upstream.

use std::io;

pub(crate) mod sealed {
    pub trait Sealed {}
}

/// Gives the kernel the I/O commands of one queue.
///
/// The trait is sealed: the rings are in this crate. The one on a real ring is
/// that of [`QueueThreads`](crate::QueueThreads).
pub trait QueueRing: sealed::Sealed + 'static {
    /// Gives the kernel one 16-byte io_uring command (`IORING_OP_URING_CMD`)
    /// with command number `op` and command area `cmd`, for the char device of
    /// the queue, which the ring holds.
    ///
    /// The ring calls `done` at most once: with `Ok(res)` after the
    /// completion, and with `Err` only when the entry certainly did not reach
    /// the kernel. In every other case it drops `done` without a call. `done`
    /// can run on any thread, also inside this call.
    ///
    /// # Safety
    ///
    /// Every address in `cmd` (the slot buffer), for as many bytes as the
    /// kernel can copy, stays valid, and nothing else reads or writes it,
    /// until `done` runs. When `done` is dropped without a call, this holds
    /// for ever.
    unsafe fn send_io_cmd(
        &self,
        op: u32,
        cmd: [u8; 16],
        done: Box<dyn FnOnce(io::Result<i32>) + Send>,
    );
}
