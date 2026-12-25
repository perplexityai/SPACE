//! The seam between the control commands and the kernel, and the error of a
//! control command.

use std::fmt;
use std::future::Future;
use std::io;

use pplx_space_ublk_uapi as ublk_sys;

/// Sends one ublk control command to the kernel.
///
/// `op` is a `UBLK_U_CMD_*` value. `cmd` is the 80-byte command area of a
/// 128-byte io_uring submission entry; it starts with a `ublksrv_ctrl_cmd`,
/// whose `addr` and `len` name `payload`. The kernel reads or writes the
/// payload before the command completes.
///
/// The port owns the payload from the call of `submit` until the completion
/// of the command. Until then the payload stays at its address, and the port
/// does not free it. The call takes it; the returned future only waits for it.
/// The future gives the payload back with the result. When the future is
/// dropped first, the port keeps the payload until the completion arrives
/// and then frees it. A port leaks a payload only when the completion can
/// never arrive, because the port itself is gone.
///
/// The result is `Ok` with the value that the kernel wrote in the
/// completion: 0, or a negated errno. It is `Err` when the command did not
/// reach the kernel, or when its completion did not come back.
///
/// The trait is sealed: the ports are in this crate.
pub trait CtrlPort: sealed::Sealed {
    /// # Safety
    ///
    /// `addr` and `len` in the header of `cmd` are the address and the size
    /// of `*payload`: the kernel reads or writes that memory. For a payload
    /// of `()`, which has size 0, both are 0.
    unsafe fn submit<T: Payload>(
        &self,
        op: u32,
        cmd: [u8; 80],
        payload: Box<T>,
    ) -> impl Future<Output = (io::Result<i32>, Box<T>)> + Send;
}

/// The memory of a control command that the kernel reads or writes: the
/// reply of a command, or the value that a command sets.
///
/// The trait is sealed: the payloads are in this crate.
///
/// # Safety
///
/// Every byte pattern of the size of the type is a value of the type,
/// because the kernel writes bytes to it. The type has no padding, because
/// the kernel reads all its bytes and padding bytes can be unset.
pub unsafe trait Payload: sealed::Sealed + Sized + Send + 'static {
    /// The `len` of the command header: the size of the type in bytes.
    const LEN: u16 = {
        assert!(size_of::<Self>() <= 0xffff);
        size_of::<Self>() as u16
    };
}

impl sealed::Sealed for u64 {}
// SAFETY: an integer. Every byte pattern is a value, and it has no padding.
unsafe impl Payload for u64 {}

impl sealed::Sealed for () {}
// SAFETY: the size is 0. The type has no byte, so the kernel reads none and
// writes none.
unsafe impl Payload for () {}

// The device info has no padding: its size is the sum of the sizes of its
// fields.
const _: () =
    assert!(size_of::<ublk_sys::ublksrv_ctrl_dev_info>() == 4 * 2 + 4 * 4 + 2 * 8 + 2 * 4 + 2 * 8);
impl sealed::Sealed for ublk_sys::ublksrv_ctrl_dev_info {}
// SAFETY: every field is an integer, so every byte pattern is a value. The
// type has no padding (the assertion above).
unsafe impl Payload for ublk_sys::ublksrv_ctrl_dev_info {}

pub(crate) mod sealed {
    pub trait Sealed {}
}

/// A ublk control command, as an error names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CtrlOp {
    GetFeatures,
    AddDev,
    DelDev,
    StartDev,
    StopDev,
    GetDevInfo,
}

impl CtrlOp {
    pub(super) fn not_sent(self, source: io::Error) -> CtrlError {
        CtrlError::Submit { op: self, source }
    }

    /// `res` is the result of a completion that is not 0.
    pub(super) fn refused(self, res: i32) -> CtrlError {
        CtrlError::Request {
            op: self,
            source: io::Error::from_raw_os_error(-res),
        }
    }
}

impl fmt::Display for CtrlOp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::GetFeatures => "get_features",
            Self::AddDev => "add_dev",
            Self::DelDev => "del_dev",
            Self::StartDev => "start_dev",
            Self::StopDev => "stop_dev",
            Self::GetDevInfo => "get_dev_info",
        })
    }
}

/// Why a control command failed.
#[derive(Debug, thiserror::Error)]
pub enum CtrlError {
    /// The command did not reach the kernel, or its completion did not come
    /// back.
    #[error("send {op} ctrl cmd to ring")]
    Submit {
        op: CtrlOp,
        #[source]
        source: io::Error,
    },
    /// The kernel completed the command with a result other than 0.
    #[error("{op} ctrl request")]
    Request {
        op: CtrlOp,
        #[source]
        source: io::Error,
    },
}

impl CtrlError {
    /// The errno of the cause, when the cause is an OS error.
    pub fn errno(&self) -> Option<i32> {
        match self {
            Self::Submit { source, .. } | Self::Request { source, .. } => source.raw_os_error(),
        }
    }
}
