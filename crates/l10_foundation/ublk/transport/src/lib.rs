//! Pieces of a ublk server: Linux capability handling for its threads, three
//! ublk constants as upstream defines them, the control handle of a device
//! with its control commands, and the wait for the block node of a
//! device. Nothing here sends a command to a kernel yet.

#[cfg(target_os = "linux")]
mod ctrl;
#[cfg(target_os = "linux")]
pub mod linux_cap;
pub mod ublk_caps;
#[cfg(target_os = "linux")]
mod wait;

#[cfg(target_os = "linux")]
pub use ctrl::{CtrlError, CtrlOp, CtrlPort, Payload, PortError, UVMUblkCtrl, UVMUblkCtrlBuilder};
#[cfg(target_os = "linux")]
pub use wait::{WaitForDevError, wait_for_ublk_dev};
