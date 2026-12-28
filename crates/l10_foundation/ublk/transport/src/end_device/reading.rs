//! The state of a device and the size of its disk, read together.

use std::path::Path;
use std::time::Duration;

use pplx_space_ublk_uapi as ublk_sys;
use tokio::time::timeout;

use super::answer::errno;
use super::{EndDeviceError, failed};
use crate::ctrl::{CTRL_PATH, open_ctrl_file};
use crate::{
    CtrlError, CtrlLimits, CtrlOp, CtrlPort, RingCtrlPort, UVMUblkCtrl, UVMUblkCtrlBuilder,
    UringCmdRing,
};

const SYS_BLOCK: &str = "/sys/class/block";

/// What [`read_device`] found at a number.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeviceRead {
    NoDevice,
    Device {
        /// 0 for a device with none.
        owner_tag: u64,
        /// The process id of the server as the driver shows it. 0 or less is
        /// none.
        server_pid: i32,
        state: DeviceState,
        disk: DiskSize,
    },
    /// The driver did not answer by the limit, or its answer was lost.
    NotKnown,
}

/// The state that the driver gives for a device.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeviceState {
    Dead,
    Live,
    /// Waits for a server that recovers it, and keeps its requests.
    Quiesced,
    /// Waits for a server that recovers it, and fails its requests.
    FailIo,
    Other(u16),
}

/// The capacity of the disk of a device, in sectors of 512 bytes. In a live
/// device with size 0 a stop has not ended; with another size one still may be
/// at work.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DiskSize {
    Sectors(u64),
    /// The size was not read, also when there is no disk. It is neither 0 nor
    /// another number.
    NotRead {
        errno: i32,
    },
}

/// Reads the state of the device `dev_id`, and then the size of its disk. It
/// changes nothing, needs no server lock, and does not open the disk: an open
/// can wait behind a stop. The two can be of different moments.
pub async fn read_device<R: UringCmdRing>(
    ring: R,
    dev_id: u32,
    limit: Duration,
) -> Result<DeviceRead, EndDeviceError> {
    let path = Path::new(CTRL_PATH);
    let file = open_ctrl_file(path).map_err(|error| EndDeviceError::ControlOpen {
        errno: errno(&error.source),
        path: error.path,
    })?;
    let mut ctrl = UVMUblkCtrlBuilder::new()
        .dev_id(dev_id)
        .with_port(RingCtrlPort::new(file, ring), CtrlLimits::new(limit));
    read_with(&mut ctrl, &disk_size, limit).await
}

/// The steps of [`read_device`], on the control handle `ctrl` of the number.
pub(super) async fn read_with<P: CtrlPort>(
    ctrl: &mut UVMUblkCtrl<P>,
    disk: &(dyn Fn(u32) -> DiskSize + Sync),
    limit: Duration,
) -> Result<DeviceRead, EndDeviceError> {
    let dev_id = ctrl.dev_info().dev_id;
    match timeout(limit, ctrl.read_device()).await {
        Err(_) | Ok(Err(CtrlError::Lost { .. })) => Ok(DeviceRead::NotKnown),
        Ok(Err(error)) => Err(failed(&error, CtrlOp::GetDevInfo)),
        Ok(Ok(None)) => Ok(DeviceRead::NoDevice),
        Ok(Ok(Some(info))) => Ok(DeviceRead::Device {
            owner_tag: info.ublksrv_flags,
            server_pid: info.ublksrv_pid,
            state: match u32::from(info.state) {
                ublk_sys::UBLK_S_DEV_DEAD => DeviceState::Dead,
                ublk_sys::UBLK_S_DEV_LIVE => DeviceState::Live,
                ublk_sys::UBLK_S_DEV_QUIESCED => DeviceState::Quiesced,
                ublk_sys::UBLK_S_DEV_FAIL_IO => DeviceState::FailIo,
                _ => DeviceState::Other(info.state),
            },
            disk: disk(dev_id),
        }),
    }
}

/// The size of the disk of `dev_id`, from the kernel's file for it.
pub(super) fn disk_size(dev_id: u32) -> DiskSize {
    size_in(Path::new(SYS_BLOCK), dev_id)
}

pub(super) fn size_in(sys_block: &Path, dev_id: u32) -> DiskSize {
    let path = sys_block.join(format!("ublkb{dev_id}")).join("size");
    match std::fs::read_to_string(path) {
        Ok(size) => size.trim_end().parse().map_or(
            DiskSize::NotRead {
                errno: libc::EINVAL,
            },
            DiskSize::Sectors,
        ),
        Err(error) => DiskSize::NotRead {
            errno: errno(&error),
        },
    }
}
