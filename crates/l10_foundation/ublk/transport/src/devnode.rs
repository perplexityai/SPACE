//! The device numbers of the block node of a ublk device. Not from upstream.

use std::io;
use std::os::unix::fs::{FileTypeExt, MetadataExt};
use std::path::{Path, PathBuf};

/// The major and minor number of a block device.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeviceNumbers {
    pub major: u32,
    pub minor: u32,
}

/// Why there are no device numbers.
#[derive(Debug, thiserror::Error)]
pub enum DevNodeError {
    #[error("{} is not a block device", path.display())]
    NotABlockDevice { path: PathBuf },
    #[error("stat {}", path.display())]
    Stat {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
}

/// The device numbers of `/dev/ublkbN` of device `dev_id`. It reads the status
/// of the node itself and does not open it: a symbolic link is not a block
/// device, whatever it names.
pub fn block_device_numbers(dev_id: u32) -> Result<DeviceNumbers, DevNodeError> {
    device_numbers_at(Path::new(&format!("/dev/ublkb{dev_id}")))
}

pub(crate) fn device_numbers_at(path: &Path) -> Result<DeviceNumbers, DevNodeError> {
    let metadata = std::fs::symlink_metadata(path).map_err(|source| DevNodeError::Stat {
        path: path.to_path_buf(),
        source,
    })?;
    if !metadata.file_type().is_block_device() {
        return Err(DevNodeError::NotABlockDevice {
            path: path.to_path_buf(),
        });
    }
    Ok(split(metadata.rdev()))
}

fn split(rdev: u64) -> DeviceNumbers {
    DeviceNumbers {
        major: libc::major(rdev),
        minor: libc::minor(rdev),
    }
}
