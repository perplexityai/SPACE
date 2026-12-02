//! Block devices identified by `major:minor`, and, on Linux, the leaf block
//! devices that back a filesystem path: the path's device, or each member of
//! a btrfs filesystem, followed through `/sys/dev/block/<major:minor>/slaves`
//! down to devices that have no slaves.

use std::fmt;

#[cfg(target_os = "linux")]
use std::collections::BTreeSet;
#[cfg(target_os = "linux")]
use std::path::{Path, PathBuf};

#[cfg(target_os = "linux")]
use pplx_space_host_command as host_command;

#[cfg(target_os = "linux")]
const SYS_DEV_BLOCK_PATH: &str = "/sys/dev/block";

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct BlockDevice {
    pub major: u64,
    pub minor: u64,
}

impl fmt::Display for BlockDevice {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}:{}", self.major, self.minor)
    }
}

#[cfg(target_os = "linux")]
pub use linux::resolve_leaf_devices;

#[cfg(target_os = "linux")]
mod linux {
    use super::*;
    use crate::host_command::Command;
    use std::os::unix::fs::{FileTypeExt as _, MetadataExt as _};

    /// The leaf block devices under `target_path`'s filesystem, sorted and
    /// without duplicates. On btrfs this runs `btrfs filesystem show --raw`
    /// within `pplx_space_host_command::PROBE_BUDGET`. Fails on a cycle in the
    /// slave graph or on a device absent from `/sys/dev/block`.
    pub fn resolve_leaf_devices(target_path: &Path) -> Result<Vec<BlockDevice>, String> {
        let source_devices = resolve_filesystem_devices(target_path)?;
        let mut leaves = BTreeSet::new();
        let mut visiting = BTreeSet::new();
        for device in source_devices {
            expand_leaf_devices(
                device,
                Path::new(SYS_DEV_BLOCK_PATH),
                &mut visiting,
                &mut leaves,
            )?;
        }
        Ok(leaves.into_iter().collect())
    }

    fn resolve_filesystem_devices(target_path: &Path) -> Result<Vec<BlockDevice>, String> {
        let statfs = nix::sys::statfs::statfs(target_path).map_err(|error| {
            format!(
                "failed to inspect filesystem for {}: {error}",
                target_path.display()
            )
        })?;
        if statfs.filesystem_type() == nix::sys::statfs::BTRFS_SUPER_MAGIC {
            return resolve_btrfs_devices(target_path);
        }

        let metadata = std::fs::metadata(target_path).map_err(|error| {
            format!(
                "failed to inspect disk I/O reservation target {}: {error}",
                target_path.display()
            )
        })?;
        Ok(vec![block_device_from_dev_t(metadata.dev())])
    }

    fn resolve_btrfs_devices(target_path: &Path) -> Result<Vec<BlockDevice>, String> {
        let output = crate::host_command::output(
            Command::new("btrfs")
                .args(["filesystem", "show", "--raw"])
                .arg(target_path),
            crate::host_command::PROBE_BUDGET,
            &[],
        )
        .map_err(|error| format!("failed to execute btrfs filesystem show: {error}"))?;
        if !output.status.success() {
            return Err(format!(
                "btrfs filesystem show failed for {}: {}",
                target_path.display(),
                String::from_utf8_lossy(&output.stderr).trim()
            ));
        }
        let paths = parse_btrfs_device_paths(&String::from_utf8_lossy(&output.stdout))?;
        paths
            .into_iter()
            .map(|path| {
                let metadata = std::fs::metadata(&path).map_err(|error| {
                    format!("failed to inspect btrfs device {}: {error}", path.display())
                })?;
                if !metadata.file_type().is_block_device() {
                    return Err(format!(
                        "btrfs member {} is not a block device",
                        path.display()
                    ));
                }
                Ok(block_device_from_dev_t(metadata.rdev()))
            })
            .collect()
    }

    fn block_device_from_dev_t(device: libc::dev_t) -> BlockDevice {
        BlockDevice {
            major: nix::sys::stat::major(device),
            minor: nix::sys::stat::minor(device),
        }
    }

    pub(super) fn parse_btrfs_device_paths(output: &str) -> Result<Vec<PathBuf>, String> {
        let paths: Vec<_> = output
            .lines()
            .filter_map(|line| {
                let trimmed = line.trim_start();
                if !trimmed.starts_with("devid ") {
                    return None;
                }
                trimmed
                    .rsplit_once(" path ")
                    .map(|(_, path)| PathBuf::from(path.trim()))
            })
            .filter(|path| !path.is_empty())
            .collect();
        if paths.is_empty() {
            return Err("btrfs filesystem show returned no member devices".into());
        }
        Ok(paths)
    }

    pub(super) fn expand_leaf_devices(
        device: BlockDevice,
        sys_dev_block: &Path,
        visiting: &mut BTreeSet<BlockDevice>,
        leaves: &mut BTreeSet<BlockDevice>,
    ) -> Result<(), String> {
        if !visiting.insert(device) {
            return Err(format!(
                "cycle detected in block-device topology at {device}"
            ));
        }
        let device_path = sys_dev_block.join(device.to_string());
        if !device_path.exists() {
            return Err(format!(
                "block device {device} is absent from {}",
                sys_dev_block.display()
            ));
        }
        let slaves_path = device_path.join("slaves");
        let mut children = Vec::new();
        if slaves_path.exists() {
            for entry in std::fs::read_dir(&slaves_path)
                .map_err(|error| format!("failed to read {}: {error}", slaves_path.display()))?
            {
                let entry = entry.map_err(|error| {
                    format!("failed to read entry in {}: {error}", slaves_path.display())
                })?;
                let dev_value =
                    std::fs::read_to_string(entry.path().join("dev")).map_err(|error| {
                        format!(
                            "failed to resolve slave {}: {error}",
                            entry.path().display()
                        )
                    })?;
                children.push(parse_block_device(dev_value.trim())?);
            }
        }
        if children.is_empty() {
            leaves.insert(device);
        } else {
            for child in children {
                expand_leaf_devices(child, sys_dev_block, visiting, leaves)?;
            }
        }
        visiting.remove(&device);
        Ok(())
    }

    fn parse_block_device(value: &str) -> Result<BlockDevice, String> {
        let (major, minor) = value
            .split_once(':')
            .ok_or_else(|| format!("invalid block device identifier {value:?}"))?;
        Ok(BlockDevice {
            major: major
                .parse()
                .map_err(|_| format!("invalid block device major in {value:?}"))?,
            minor: minor
                .parse()
                .map_err(|_| format!("invalid block device minor in {value:?}"))?,
        })
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests;
