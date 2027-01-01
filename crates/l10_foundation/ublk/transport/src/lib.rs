//! Pieces of a ublk server: Linux capability handling for its threads, three
//! ublk constants as upstream defines them, the control handle of a device
//! with its control commands, a probe of the control device, the wait for the
//! block node of a device, the I/O buffer and queue of a device, and the trait
//! of a target with its basic parameters and `request_range`, the jobs of
//! the slots of a queue, the lock that a server holds, a device with its
//! target, the first failure of its queues, the device numbers of its block
//! node, and in [`impls`] a target on a flat file. [`CtrlRing`] sends the control commands to a kernel, and
//! [`QueueThreads`] serves each queue on a thread with a ring of its own.
//!
//! # The end of a device
//!
//! A process never stops or deletes a device that it serves. A stop waits for
//! the requests that are in flight, and a process that is killed inside its
//! own stop is not reaped. So the crate refuses both there, and the server
//! waits ([`UVMUblkDev::wait_stop_and_close`]) and exits, while another
//! process calls [`end_device`]. A delete that is sent while a stop hangs
//! holds up every add and every delete of a device on the node, so it is sent
//! only when the stop was answered and the server is gone.
//!
//! No test runs a kernel, so this order is not proven by one.

#[cfg(target_os = "linux")]
mod claim;
#[cfg(target_os = "linux")]
mod claim_place;
#[cfg(target_os = "linux")]
mod ctrl;
#[cfg(target_os = "linux")]
mod dev;
#[cfg(target_os = "linux")]
mod devnode;
#[cfg(target_os = "linux")]
mod end_device;
#[cfg(target_os = "linux")]
mod errno;
#[cfg(target_os = "linux")]
mod failure;
#[cfg(target_os = "linux")]
mod flush;
#[cfg(target_os = "linux")]
pub mod impls;
#[cfg(target_os = "linux")]
mod in_flight;
#[cfg(target_os = "linux")]
mod io_buffer;
#[cfg(target_os = "linux")]
pub mod linux_cap;
#[cfg(test)]
#[cfg(target_os = "linux")]
mod log_order_tests;
#[cfg(target_os = "linux")]
mod probe;
#[cfg(target_os = "linux")]
mod queue;
#[cfg(target_os = "linux")]
mod queue_thread;
#[cfg(target_os = "linux")]
mod served;
#[cfg(target_os = "linux")]
mod server_lock;
#[cfg(target_os = "linux")]
mod slot;
#[cfg(target_os = "linux")]
mod target;
#[cfg(all(target_os = "linux", feature = "test-support"))]
pub mod test_support;
pub mod ublk_caps;
#[cfg(target_os = "linux")]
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
pub use dev::{
    DevError, DevLimits, Geometry, QueueWorkError, QueueWorkers, Started, UVMUblkDev,
    UVMUblkDevBuilder,
};
#[cfg(target_os = "linux")]
pub use devnode::{DevNodeError, DeviceNumbers, block_device_numbers};
#[cfg(target_os = "linux")]
pub use end_device::{
    DeviceEnd, DeviceRead, DeviceState, DiskSize, EndDeviceError, KillReason, end_device,
    end_device_after_stop, give_up_device, read_device,
};
#[cfg(target_os = "linux")]
pub use failure::{QueueReport, ServeFailure, ServeFailureKind};
#[cfg(target_os = "linux")]
pub use io_buffer::{IOBuffer, IoBufferError, UserBuffer};
#[cfg(target_os = "linux")]
pub use probe::{ProbeError, probe_control_device};
#[cfg(target_os = "linux")]
pub use queue::{
    QueueError, QueueRing, SlotError, UVMUblkQueue, UblkDescOperation, UblkQueueIoDesc,
};
#[cfg(target_os = "linux")]
pub use queue_thread::QueueThreads;
#[cfg(target_os = "linux")]
pub use served::serves_device;
#[cfg(target_os = "linux")]
pub use server_lock::{FlushHookEnd, ServerLock, ServerLockError};
#[cfg(target_os = "linux")]
pub use slot::{DeviceTarget, QueueEnd, SlotTaskError, run_slots};
#[cfg(target_os = "linux")]
pub use target::{
    BLOCK_SHIFT, UVMUblkTarget, WriteGuard, WriteMethod, basic_params, request_range,
};
#[cfg(target_os = "linux")]
pub use wait::{WaitForDevError, wait_for_ublk_dev};
