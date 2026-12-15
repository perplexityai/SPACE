//! Node-local block device ownership. Guest mount paths and drive slots
//! belong to the runtime, not the disk provider.

use std::{future::Future, path::PathBuf, pin::Pin};

use pplx_space_sandbox_model::SandboxId;
use pplx_space_volume_model::VolumeId;

/// A delayed close must not disconnect a later use of the same volume,
/// even if that use belongs to the same sandbox.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct DiskBinding {
    pub volume_id: VolumeId,
    pub sandbox_id: SandboxId,
    pub attach_operation_id: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BlockDevice {
    pub host_path: PathBuf,
    pub size_bytes: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum DiskError {
    #[error("volume not found")]
    NotFound,
    #[error("volume binding conflict")]
    Busy,
    #[error("disk backend unavailable")]
    BackendUnavailable,
    /// The mutation may have happened. Verify before proceeding; do not
    /// retry blindly or release the volume.
    #[error("disk operation outcome unknown")]
    OutcomeUnknown,
}

pub type DiskFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, DiskError>> + Send + 'a>>;

pub trait VolumeDisk: Send + Sync {
    /// Repeated opens of an active binding return the same block device.
    /// A closed generation must not be reopened by a late replay.
    fn open(&self, binding: DiskBinding) -> DiskFuture<'_, BlockDevice>;

    /// After unmount, disconnect only this binding. Closing a binding
    /// that is already gone is a no-op, not proof of non-exposure.
    fn close(&self, binding: DiskBinding) -> DiskFuture<'_, ()>;
}

#[cfg(any(test, feature = "test-support"))]
pub mod fake {
    use std::collections::{HashMap, HashSet, VecDeque};
    use tokio::sync::Mutex;

    use super::*;

    /// Caller-supplied device descriptions only; never opens a host path.
    #[derive(Default)]
    pub struct FakeVolumeDisk {
        devices: HashMap<VolumeId, BlockDevice>,
        state: Mutex<State>,
    }

    #[derive(Default)]
    struct State {
        active: HashMap<VolumeId, DiskBinding>,
        closed: HashSet<DiskBinding>,
        open_errors: VecDeque<DiskError>,
        close_errors: VecDeque<DiskError>,
    }

    impl FakeVolumeDisk {
        pub fn with_device(mut self, volume_id: VolumeId, device: BlockDevice) -> Self {
            self.devices.insert(volume_id, device);
            self
        }

        pub async fn fail_next_open(&self, error: DiskError) {
            self.state.lock().await.open_errors.push_back(error);
        }

        pub async fn fail_next_close(&self, error: DiskError) {
            self.state.lock().await.close_errors.push_back(error);
        }
    }

    impl VolumeDisk for FakeVolumeDisk {
        fn open(&self, binding: DiskBinding) -> DiskFuture<'_, BlockDevice> {
            Box::pin(async move {
                let id = binding.volume_id;
                let device = self.devices.get(&id).ok_or(DiskError::NotFound)?;
                let mut state = self.state.lock().await;
                if let Some(owner) = state.active.get(&id) {
                    return if owner == &binding {
                        Ok(device.clone())
                    } else {
                        Err(DiskError::Busy)
                    };
                }
                if state.closed.contains(&binding) {
                    return Err(DiskError::Busy);
                }
                if let Some(error) = state.open_errors.pop_front() {
                    return Err(error);
                }
                state.active.insert(id, binding);
                Ok(device.clone())
            })
        }

        fn close(&self, binding: DiskBinding) -> DiskFuture<'_, ()> {
            Box::pin(async move {
                let mut state = self.state.lock().await;
                if state.active.get(&binding.volume_id) == Some(&binding) {
                    if let Some(error) = state.close_errors.pop_front() {
                        return Err(error);
                    }
                    state.active.remove(&binding.volume_id);
                }
                state.closed.insert(binding);
                Ok(())
            })
        }
    }
}

#[cfg(test)]
mod tests;
