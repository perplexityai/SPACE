//! Ends a ublk disk device from a process of its own.
//!
//! A process that stops the device it serves can block for ever in the
//! kernel. [`end_volume_device`] therefore runs a small program for the stop
//! and the delete, waits for it with a limit, and says how the device ended.
//! The README gives the rules.

mod answer;
mod caller;
mod device;
#[cfg(target_os = "linux")]
mod driver;
mod launcher;
mod note;
mod program;
mod request;

#[cfg(all(test, target_os = "linux"))]
mod added_tests;

pub use answer::{EndAnswer, EndFailure, EndOutcome, IoStep, KillReason, NoteFault, NoteState};
pub use caller::end_volume_device;
pub use device::{
    BeforeStop, DeviceCall, DeviceCalls, DeviceRead, DeviceState, DeviceTarget, DiskSize,
};
pub use launcher::{Launched, Launcher};
pub use note::prepare_end;
#[cfg(target_os = "linux")]
pub use program::end_in_this_process;
pub use program::{run_helper, run_helper_with};
pub use request::{EndHow, EndRequest};
