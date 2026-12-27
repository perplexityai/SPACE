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
/// The port owns the payload from the call of `submit`. The call takes it;
/// the returned future only waits for the completion. Until the completion the
/// payload stays at its address, and the port does not free it.
///
/// The future gives one of:
///
/// - `Ok((res, payload))`: the command completed with `res`, which is 0 or a
///   negated errno, and the payload is back.
/// - `Err(PortError::NotSent)`: the command did not reach the kernel, and the
///   port frees the payload, because the kernel never had it.
/// - `Err(PortError::CompletionLost)`: the completion of the command did not
///   come back, and the port keeps the payload for ever, because the kernel
///   may still write to it.
///
/// When the future is dropped first, the port keeps the payload until the
/// completion and then frees it.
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
    ) -> impl Future<Output = Result<(i32, Box<T>), PortError>> + Send;
}

/// Why a port gave no result of a command.
#[derive(Debug, thiserror::Error)]
pub enum PortError {
    /// The kernel never had the command. The payload is freed.
    #[error("the control command did not reach the kernel")]
    NotSent(#[source] io::Error),
    /// The kernel may have run the command. The payload is kept for ever.
    #[error("the completion of the control command did not come back")]
    CompletionLost,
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

/// `ublk_params` as the kernel reads and writes it: the fields of
/// `ublk_params` at their offsets, and the 4 bytes of padding that
/// `ublk_params` has between `dma` and `seg` as the field `pad`. A value that
/// is made from a `ublk_params` has zeros there.
#[repr(C)]
pub(super) struct ParamsPayload {
    len: u32,
    types: u32,
    basic: ublk_sys::ublk_param_basic,
    discard: ublk_sys::ublk_param_discard,
    devt: ublk_sys::ublk_param_devt,
    zoned: ublk_sys::ublk_param_zoned,
    dma: ublk_sys::ublk_param_dma_align,
    pad: [u8; 4],
    seg: ublk_sys::ublk_param_segment,
}

impl ParamsPayload {
    /// What `GET_PARAMS` gives the kernel: `len` is the size of the
    /// payload, and every other byte is 0.
    pub(super) fn empty() -> Self {
        Self::from(ublk_sys::ublk_params {
            len: u32::from(Self::LEN),
            ..Default::default()
        })
    }
}

impl From<ublk_sys::ublk_params> for ParamsPayload {
    fn from(params: ublk_sys::ublk_params) -> Self {
        let ublk_sys::ublk_params {
            len,
            types,
            basic,
            discard,
            devt,
            zoned,
            dma,
            seg,
        } = params;
        Self {
            len,
            types,
            basic,
            discard,
            devt,
            zoned,
            dma,
            pad: [0; 4],
            seg,
        }
    }
}

impl From<ParamsPayload> for ublk_sys::ublk_params {
    fn from(payload: ParamsPayload) -> Self {
        let ParamsPayload {
            len,
            types,
            basic,
            discard,
            devt,
            zoned,
            dma,
            pad: _,
            seg,
        } = payload;
        Self {
            len,
            types,
            basic,
            discard,
            devt,
            zoned,
            dma,
            seg,
        }
    }
}

// Each part of the parameters has no padding: its size is the sum of the
// sizes of its fields.
const _: () = {
    assert!(size_of::<ublk_sys::ublk_param_basic>() == 4 + 4 + 2 * 4 + 2 * 8);
    assert!(size_of::<ublk_sys::ublk_param_discard>() == 4 * 4 + 2 * 2);
    assert!(size_of::<ublk_sys::ublk_param_devt>() == 4 * 4);
    assert!(size_of::<ublk_sys::ublk_param_zoned>() == 3 * 4 + 20);
    assert!(size_of::<ublk_sys::ublk_param_dma_align>() == 4 + 4);
    assert!(size_of::<ublk_sys::ublk_param_segment>() == 8 + 4 + 2 + 2);
};
// The payload has no padding: its size is the sum of the sizes of its
// fields. It has the size and the alignment of `ublk_params`, and each field
// of `ublk_params` at the same offset.
const _: () = {
    use std::mem::offset_of;
    use ublk_sys::ublk_params;
    assert!(size_of::<ParamsPayload>() == 2 * 4 + 32 + 20 + 16 + 32 + 8 + 4 + 16);
    assert!(size_of::<ParamsPayload>() == size_of::<ublk_params>());
    assert!(align_of::<ParamsPayload>() == align_of::<ublk_params>());
    assert!(offset_of!(ParamsPayload, len) == offset_of!(ublk_params, len));
    assert!(offset_of!(ParamsPayload, types) == offset_of!(ublk_params, types));
    assert!(offset_of!(ParamsPayload, basic) == offset_of!(ublk_params, basic));
    assert!(offset_of!(ParamsPayload, discard) == offset_of!(ublk_params, discard));
    assert!(offset_of!(ParamsPayload, devt) == offset_of!(ublk_params, devt));
    assert!(offset_of!(ParamsPayload, zoned) == offset_of!(ublk_params, zoned));
    assert!(offset_of!(ParamsPayload, dma) == offset_of!(ublk_params, dma));
    assert!(offset_of!(ParamsPayload, seg) == offset_of!(ublk_params, seg));
};
impl sealed::Sealed for ParamsPayload {}
// SAFETY: every field is an integer or an array of bytes, in this struct and
// in its parts, so every byte pattern is a value. The type has no padding
// (the assertions above).
unsafe impl Payload for ParamsPayload {}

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
    SetParams,
    GetParams,
    StartUserRecovery,
    EndUserRecovery,
    UpdateSize,
}

impl CtrlOp {
    pub(super) fn not_sent(self, source: io::Error) -> CtrlError {
        CtrlError::Submit { op: self, source }
    }

    /// The error of a command that the port gave no result of.
    pub(super) fn failed(self, error: PortError) -> CtrlError {
        match error {
            PortError::NotSent(source) => self.not_sent(source),
            PortError::CompletionLost => CtrlError::Lost { op: self },
        }
    }

    /// `res` is the result of a completion that is not 0.
    pub(super) fn refused(self, res: i32) -> CtrlError {
        CtrlError::Request {
            op: self,
            source: io::Error::from_raw_os_error(res.checked_neg().unwrap_or(i32::MAX)),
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
            Self::SetParams => "set_params",
            Self::GetParams => "get_params",
            Self::StartUserRecovery => "start_user_recovery",
            Self::EndUserRecovery => "end_user_recovery",
            Self::UpdateSize => "update_size",
        })
    }
}

/// Why a control command failed.
#[derive(Debug, thiserror::Error)]
pub enum CtrlError {
    /// The command did not reach the kernel.
    #[error("send {op} ctrl cmd to ring")]
    Submit {
        op: CtrlOp,
        #[source]
        source: io::Error,
    },
    /// The state of the device in the kernel is unknown. The command was sent
    /// and its completion did not come back, `start_user_recovery` got `EINTR`
    /// at or after its deadline, or `del_dev` or `start_user_recovery` got
    /// `EINTR` and a later command of the same call was not sent. `stop_dev`
    /// and `del_dev` also fail so, and send nothing, after a delete of the
    /// handle that may have happened.
    #[error("{op} ctrl cmd: the outcome is unknown")]
    Lost { op: CtrlOp },
    /// The kernel completed the command with a result other than 0.
    #[error("{op} ctrl request")]
    Request {
        op: CtrlOp,
        #[source]
        source: io::Error,
    },
    /// The handle has no device id. Nothing was sent.
    /// Also, for a future of `update_size` that is first polled after a
    /// delete of its device began: whether it was made before the delete, or
    /// after one that was dropped or ended in `Lost`.
    #[error("{op} needs a device id")]
    NoDevice { op: CtrlOp },
    /// The handle did not start its device. Nothing was sent.
    #[error("{op} needs a started device")]
    NotStarted { op: CtrlOp },
}

impl CtrlError {
    /// The errno of the cause, when the cause is an OS error.
    pub fn errno(&self) -> Option<i32> {
        match self {
            Self::Submit { source, .. } | Self::Request { source, .. } => source.raw_os_error(),
            Self::Lost { .. } | Self::NoDevice { .. } | Self::NotStarted { .. } => None,
        }
    }
}
