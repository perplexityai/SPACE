//! Stand-ins for the kernel and the queue workers, for the tests of another
//! crate. With them such a test drives the real [`UVMUblkDev`](crate::UVMUblkDev):
//! its control commands go to a [`ScriptedCtrlPort`] and [`HeldWorkers`] only
//! keeps the report of each queue. Nothing here is about a real ublk device.

use std::io;
use std::sync::{Arc, Mutex, PoisonError};

use pplx_space_ublk_uapi as ublk_sys;

pub use crate::ctrl::scripted_port::{Reply, ScriptedCtrlPort};
use crate::dev::sealed;
use crate::served::CharDev;
use crate::{DeviceTarget, QueueReport, QueueWorkers, UVMUblkTarget};

/// Queue workers that serve nothing. The test ends each queue through its
/// report. `spawn` drops the char device and the target at once, while a real
/// worker holds them as long as it serves: no test on these workers can say
/// anything about when the target or the device is let go.
#[derive(Clone, Default)]
pub struct HeldWorkers(Arc<Mutex<Vec<QueueReport>>>);

impl HeldWorkers {
    /// The reports of the queues spawned so far, in the order of the queues.
    pub fn take(&self) -> Vec<QueueReport> {
        std::mem::take(&mut *self.0.lock().unwrap_or_else(PoisonError::into_inner))
    }
}

impl sealed::Sealed for HeldWorkers {}

impl<T: UVMUblkTarget> QueueWorkers<T> for HeldWorkers {
    fn spawn(
        &self,
        _qid: u16,
        _dev_info: ublk_sys::ublksrv_ctrl_dev_info,
        _cdev: Arc<CharDev>,
        _tgt: DeviceTarget<T>,
        report: QueueReport,
    ) -> io::Result<()> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(report);
        Ok(())
    }
}
