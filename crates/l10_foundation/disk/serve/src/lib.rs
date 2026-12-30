//! Parts of the process that serves a sandbox disk; see `README.md`.

mod queue_end;
mod volume;
mod witness;

#[cfg(target_os = "linux")]
pub use queue_end::{AwaitStop, DeviceCall, end_process_if_device_stands};
pub use queue_end::{DEVICE_STANDS_EXIT_CODE, EndedQueue, QueueEnds, STOP_LIMIT, ServingDevice};
pub use volume::{Volume, VolumeSize, VolumeSizeError};
pub use witness::{WitnessVerdict, check_witness};
