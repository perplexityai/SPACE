//! Pieces of a ublk server: Linux capability handling for its threads, three
//! ublk constants as upstream defines them, the control handle of a device
//! with its control commands, the wait for the block node of a device, the
//! lock that a server holds, and the calls that end a device from another
//! process. [`CtrlRing`] sends the control commands to a kernel.
//!
//! # The end of a device
//!
//! A process never stops or deletes a device that it serves. A stop waits for
//! the requests that are in flight, and a process that is killed inside its
//! own stop is not reaped. So the crate refuses both there, and the server
//! waits and exits, while another
//! process calls [`end_device`]. A delete that is sent while a stop hangs
//! holds up every add and every delete of a device on the node, so it is sent
//! only when the stop was answered and the server is gone.
//!
//! No test runs a kernel, so this order is not proven by one.

#[cfg(target_os = "linux")]
#[allow(dead_code)] // Only until PR 2 adds the device.
mod claim;
#[cfg(target_os = "linux")]
#[allow(dead_code)] // Only until PR 2 adds the device.
mod claim_place;
#[cfg(target_os = "linux")]
#[allow(dead_code)] // Only until PR 2 adds the device.
mod ctrl;
#[cfg(target_os = "linux")]
#[allow(dead_code)] // Only until PR 2 adds the device.
mod end_device;
#[cfg(target_os = "linux")]
#[allow(dead_code)] // Only until PR 2 adds the device.
mod failure;
#[cfg(target_os = "linux")]
#[allow(dead_code)] // Only until PR 2 adds the device.
mod in_flight;
#[cfg(target_os = "linux")]
pub mod linux_cap;
#[cfg(target_os = "linux")]
#[allow(dead_code)] // Only until PR 2 adds the device.
mod served;
#[cfg(target_os = "linux")]
#[allow(dead_code)] // Only until PR 2 adds the device.
mod server_lock;
pub mod ublk_caps;
#[cfg(target_os = "linux")]
#[allow(dead_code)] // Only until PR 2 adds the device.
mod uring;
#[cfg(target_os = "linux")]
mod wait;

#[cfg(target_os = "linux")]
pub use ctrl::{
    CommandEnd, CtrlError, CtrlLimits, CtrlOp, CtrlOpenError, CtrlPathError, CtrlPort, CtrlRing,
    EndCommand, Held, IoBufBytes, IoBufBytesError, Payload, PortError, RingCtrlPort, UVMUblkCtrl,
    UVMUblkCtrlBuilder, UringCmdRing,
};
#[cfg(target_os = "linux")]
pub use end_device::{
    DeviceEnd, DeviceRead, DeviceState, DiskSize, EndDeviceError, KillReason, end_device,
    end_device_after_stop, give_up_device, read_device,
};
#[cfg(target_os = "linux")]
pub use failure::{ServeFailure, ServeFailureKind};
#[cfg(target_os = "linux")]
pub use served::serves_device;
#[cfg(target_os = "linux")]
pub use server_lock::{FlushHookEnd, ServerLock, ServerLockError};
#[cfg(target_os = "linux")]
pub use wait::{WaitForDevError, wait_for_ublk_dev};
