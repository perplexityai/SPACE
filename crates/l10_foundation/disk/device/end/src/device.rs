use std::{
    future::Future,
    io,
    num::{NonZeroI32, NonZeroU64},
    path::PathBuf,
    pin::Pin,
    time::Duration,
};

use crate::{EndFailure, EndOutcome};

/// Runs right before each stop is sent. If it fails, that stop must not be
/// sent.
pub type BeforeStop<'a> = &'a mut (dyn FnMut() -> io::Result<()> + Send);

pub type DeviceCall<'a, T> = Pin<Box<dyn Future<Output = T> + 'a>>;

/// The calls to the ublk driver.
///
/// Each call returns by its limit. A call that ends a device checks the
/// owner tag first, runs `before_stop` right before every stop it sends, and
/// deletes the device only after a stop that was answered and when the device
/// no longer reads live. It answers [`EndOutcome::Stuck`] whenever a stop may
/// still be out, and only then or when it sent none. If `before_stop` fails,
/// or the stop after it is not sent, the answer is a failure of
/// [`IoStep::Stop`](crate::IoStep::Stop).
pub trait DeviceCalls {
    /// Reads the device. It opens nothing and takes no lock.
    fn read_device(
        &self,
        dev_id: u32,
        limit: Duration,
    ) -> DeviceCall<'_, Result<DeviceRead, EndFailure>>;

    /// Ends a device that no stop was sent to. A device that waits for
    /// recovery is left as it is.
    fn end_device<'a>(
        &'a self,
        device: &'a DeviceTarget,
        before_stop: BeforeStop<'a>,
        limit: Duration,
    ) -> DeviceCall<'a, EndOutcome>;

    /// Ends a device that a stop may already be out for. Until the device is
    /// dead it only reads.
    fn end_device_after_stop<'a>(
        &'a self,
        device: &'a DeviceTarget,
        before_stop: BeforeStop<'a>,
        limit: Duration,
    ) -> DeviceCall<'a, EndOutcome>;

    /// Ends a device that waits for recovery, and loses the writes that the
    /// driver holds. [`EndHow::GiveUp`](crate::EndHow::GiveUp) says when a
    /// caller may ask for it. A live device whose server is not
    /// [`DeviceTarget::server_pid`] is left as it is.
    fn give_up_device<'a>(
        &'a self,
        device: &'a DeviceTarget,
        before_stop: BeforeStop<'a>,
        limit: Duration,
    ) -> DeviceCall<'a, EndOutcome>;
}

/// The device that a call is for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeviceTarget {
    pub write_file: PathBuf,
    pub claim_dir: PathBuf,
    pub dev_id: u32,
    pub owner_tag: NonZeroU64,
    pub server_pid: Option<NonZeroI32>,
}

/// What a read of a device found. The state and the size can be from
/// different moments.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeviceRead {
    NoDevice,
    Device {
        /// 0 if the device has no readable tag.
        owner_tag: u64,
        /// The process id of the server as the driver shows it. 0 or less is
        /// none.
        server_pid: i32,
        state: DeviceState,
        disk: DiskSize,
    },
    /// The driver gave no answer by the limit.
    NotKnown,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeviceState {
    Dead,
    Live,
    /// Waits for recovery.
    Quiesced,
    FailIo,
    Other(u16),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DiskSize {
    Sectors(u64),
    NotRead,
}
