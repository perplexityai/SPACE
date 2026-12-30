//! The control port on an io_uring ring: the control device, and a ring that
//! gives the kernel one command for it. Not from upstream.
//!
//! The ring that reaches a kernel is [`CtrlRing`](super::CtrlRing); the tests
//! of this port use a fake ring.

use std::fs::File;
use std::future::Future;
use std::io;
use std::mem::offset_of;
use std::os::fd::{AsFd, BorrowedFd};
use std::sync::Arc;

use pplx_space_ublk_uapi as ublk_sys;

use super::port::{CtrlPort, Held, Payload, PortError, sealed};
use crate::in_flight::prepare;

/// Gives the kernel one io_uring command.
///
/// The trait is sealed: the rings are in this crate.
pub trait UringCmdRing: sealed::Sealed + Send + Sync + 'static {
    /// Gives the kernel one 128-byte io_uring entry of `IORING_OP_URING_CMD`
    /// for `fd`, with command number `op` and command area `cmd`.
    ///
    /// The ring calls `done` at most once: with `Ok(res)` after the
    /// completion, and with `Err` only when the entry certainly did not reach
    /// the kernel. In every other case (the ring went away, the state is
    /// unknown) it drops `done` without a call. `done` can run on any thread,
    /// also inside this call.
    ///
    /// `fd` is borrowed for this call only: the ring reads its number inside
    /// the call. [`RingCtrlPort`] keeps the file open after the call: `done`
    /// holds a share of it until `done` runs, and for ever when `done` is
    /// dropped without a call.
    ///
    /// The method is unsafe because the seal of the trait stops another crate
    /// from implementing it, not from calling it on a ring of this crate.
    ///
    /// # Safety
    ///
    /// The contract of [`CtrlPort::submit`], for every address in `cmd`: the
    /// memory that it names, for the length that `cmd` gives, is valid, and
    /// nothing else writes it, until `done` runs. When `done` is dropped
    /// without a call, this holds for ever.
    ///
    /// The file of `fd` stays open until `done` runs, and for ever when `done`
    /// is dropped without a call: an entry that is queued names the number of
    /// the descriptor, not the file.
    ///
    /// [`RingCtrlPort`] calls it only when `addr` and `len` in the header of
    /// `cmd` name the payload that the port holds. It does not check what `op`
    /// makes the kernel do with that memory, or the rest of `cmd`: the caller of
    /// [`CtrlPort::submit`] still answers for those.
    unsafe fn send_uring_cmd(
        &self,
        fd: BorrowedFd<'_>,
        op: u32,
        cmd: [u8; 80],
        done: Box<dyn FnOnce(io::Result<i32>) + Send>,
    );

    /// [`Self::send_uring_cmd`], for a command that the kernel can hold
    /// without limit. A drop of the result asks the ring to end the command.
    /// The command then completes as any other does, and `done` runs as it
    /// says above; an end is only asked for, and may not happen. A ring that
    /// cannot end a command returns an empty value.
    ///
    /// # Safety
    ///
    /// The contract of [`Self::send_uring_cmd`].
    unsafe fn send_endable_uring_cmd(
        &self,
        fd: BorrowedFd<'_>,
        op: u32,
        cmd: [u8; 80],
        done: Box<dyn FnOnce(io::Result<i32>) + Send>,
    ) -> EndCommand {
        // SAFETY: the contract of this method.
        unsafe { self.send_uring_cmd(fd, op, cmd, done) };
        EndCommand::default()
    }
}

/// Asks, when it is dropped, for the end of one command of a ring. The empty
/// value, the default, asks for nothing.
#[derive(Default)]
#[must_use = "a drop asks for the end of the command"]
pub struct EndCommand(Option<Box<dyn FnOnce() + Send>>);

impl EndCommand {
    pub(crate) fn new(end: impl FnOnce() + Send + 'static) -> Self {
        Self(Some(Box::new(end)))
    }
}

impl Drop for EndCommand {
    fn drop(&mut self) {
        if let Some(end) = self.0.take() {
            end();
        }
    }
}

/// The [`CtrlPort`] on the control device and a [`UringCmdRing`].
pub struct RingCtrlPort<R> {
    /// Shared with each command in flight, which names its descriptor number.
    file: Arc<File>,
    ring: R,
}

impl<R: UringCmdRing> RingCtrlPort<R> {
    pub(crate) fn new(file: File, ring: R) -> Self {
        Self {
            file: Arc::new(file),
            ring,
        }
    }
}

/// Whether the header of `cmd` names `payload`: `len` is its size, and `addr`
/// is its address, or 0 for a payload of size 0.
///
/// It reads the bytes of the command and shares no code with the function that
/// writes them, so that one fault cannot change both.
fn names_payload<T: Payload>(cmd: &[u8; 80], payload: &T) -> bool {
    const LEN_AT: usize = offset_of!(ublk_sys::ublksrv_ctrl_cmd, len);
    const ADDR_AT: usize = offset_of!(ublk_sys::ublksrv_ctrl_cmd, addr);
    let mut len = [0; 2];
    len.copy_from_slice(&cmd[LEN_AT..LEN_AT + 2]);
    let mut addr = [0; 8];
    addr.copy_from_slice(&cmd[ADDR_AT..ADDR_AT + 8]);
    let address = if T::LEN == 0 {
        0
    } else {
        std::ptr::from_ref(payload).addr() as u64
    };
    u16::from_ne_bytes(len) == T::LEN && u64::from_ne_bytes(addr) == address
}

impl<R: UringCmdRing> RingCtrlPort<R> {
    /// Gives the ring a command whose header names `payload`; with `endable`,
    /// so that the ring can be asked to end it.
    ///
    /// # Safety
    ///
    /// The contract of [`CtrlPort::submit`].
    unsafe fn give<T: Payload>(
        &self,
        op: u32,
        cmd: [u8; 80],
        payload: Box<T>,
        endable: bool,
    ) -> (
        EndCommand,
        impl Future<Output = Result<(i32, Box<T>), PortError>> + Send + use<R, T>,
    ) {
        let named = names_payload(&cmd, &*payload);
        let mut end = EndCommand::default();
        // The command holds its payload and a share of the file, because an
        // entry that is queued names its descriptor number.
        let (done, completion) = prepare(payload, Arc::clone(&self.file));
        if named {
            if endable {
                // SAFETY: the header of `cmd` names `payload`, as checked
                // above, and `done` holds the payload and a share of the file
                // until it runs, and leaks both when it is dropped without a
                // call. What `op` makes the kernel do with that memory, and the
                // rest of `cmd`, are the contract of the caller of `give`.
                end = unsafe {
                    self.ring
                        .send_endable_uring_cmd(self.file.as_fd(), op, cmd, done)
                };
            } else {
                // SAFETY: as in the branch above.
                unsafe { self.ring.send_uring_cmd(self.file.as_fd(), op, cmd, done) };
            }
        } else {
            done(Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "the command does not name its payload",
            )));
        }
        (end, completion)
    }
}

impl<R: UringCmdRing> sealed::Sealed for RingCtrlPort<R> {}

impl<R: UringCmdRing> CtrlPort for RingCtrlPort<R> {
    /// A command whose header names `payload` goes to the ring unchanged.
    /// Another command does not reach the ring: it is not sent.
    unsafe fn submit<T: Payload>(
        &self,
        op: u32,
        cmd: [u8; 80],
        payload: Box<T>,
    ) -> impl Future<Output = Result<(i32, Box<T>), PortError>> + Send {
        // The driver holds these two until every slot of every queue has
        // fetched, which may never happen.
        let endable = matches!(
            op,
            ublk_sys::UBLK_U_CMD_START_DEV | ublk_sys::UBLK_U_CMD_END_USER_RECOVERY
        );
        // SAFETY: the contract of this method.
        let (end, completion) = unsafe { self.give(op, cmd, payload, endable) };
        async move {
            // Dropped with this future, also when the caller drops it before
            // the completion.
            let _end = end;
            completion.await
        }
    }

    unsafe fn submit_endable<T: Payload>(
        &self,
        op: u32,
        cmd: [u8; 80],
        payload: Box<T>,
    ) -> (EndCommand, Held<T>) {
        // SAFETY: the contract of this method.
        let (end, completion) = unsafe { self.give(op, cmd, payload, true) };
        (end, Box::pin(completion))
    }
}
