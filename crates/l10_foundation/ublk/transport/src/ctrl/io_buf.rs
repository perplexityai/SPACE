//! The size of an I/O buffer of a device. Not from upstream.

use pplx_space_ublk_uapi as ublk_sys;

/// The `max_io_buf_bytes` that a device is asked for: a multiple of 4096 from
/// [`Self::MIN`] to [`Self::MAX`].
///
/// What the driver does with the value, read in the kernel's
/// `drivers/block/ublk_drv.c`, not run:
///
/// - `ADD_DEV` rounds it down to the page size of the kernel
///   (`ublk_align_max_io_size`). On a kernel with pages larger than 4096 bytes
///   the device info after `ADD_DEV` can hold a smaller value, and the server
///   of the device uses that one.
/// - `SET_PARAMS` refuses a `max_sectors` above this value divided by 512
///   (`ublk_validate_params`).
/// - The offset of a byte inside one buffer has `UBLK_IO_BUF_BITS` (25) bits
///   in the uapi.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IoBufBytes(u32);

impl IoBufBytes {
    pub const MIN: u32 = 4096;
    pub const MAX: u32 = 1 << ublk_sys::UBLK_IO_BUF_BITS;
    /// 256 KiB: upstream's value, not measured for this system.
    pub const DEFAULT: Self = Self(256 * 1024);

    pub fn new(bytes: u32) -> Result<Self, IoBufBytesError> {
        if bytes < Self::MIN {
            Err(IoBufBytesError::TooSmall(bytes))
        } else if bytes > Self::MAX {
            Err(IoBufBytesError::TooLarge(bytes))
        } else if !bytes.is_multiple_of(4096) {
            Err(IoBufBytesError::NotAMultipleOf4096(bytes))
        } else {
            Ok(Self(bytes))
        }
    }

    pub fn get(self) -> u32 {
        self.0
    }
}

/// Why a number of bytes is no [`IoBufBytes`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum IoBufBytesError {
    #[error("I/O buffer of {0} bytes is below {min}", min = IoBufBytes::MIN)]
    TooSmall(u32),
    #[error("I/O buffer of {0} bytes is above {max}", max = IoBufBytes::MAX)]
    TooLarge(u32),
    #[error("I/O buffer of {0} bytes is not a multiple of 4096")]
    NotAMultipleOf4096(u32),
}
