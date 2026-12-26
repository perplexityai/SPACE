//! The checks on the device before the first write to it.

use std::{
    fs::{self, File, OpenOptions},
    io::{Seek, SeekFrom},
    os::unix::fs::{FileTypeExt, MetadataExt, OpenOptionsExt},
    path::Path,
};

use crate::{Asked, MkfsError, NewWriteFile, Served, io};

/// Whether the device is still the one of the new write file: by what the serve
/// says and by what the path names.
pub(crate) struct Serve<'a> {
    pub(crate) file: &'a NewWriteFile,
    pub(crate) ask: &'a mut dyn FnMut() -> Option<Served>,
    pub(crate) number_at: &'a mut dyn FnMut(&Path) -> Option<u64>,
}

impl Serve<'_> {
    pub(crate) fn confirm(&mut self, at: Asked) -> Result<(), MkfsError> {
        let served = (self.ask)();
        if served != Some(self.file.served()) {
            return Err(MkfsError::NotStillServed { at, served });
        }
        let number = libc::makedev(self.file.major, self.file.minor);
        if (self.number_at)(&self.file.path) != Some(number) {
            return Err(MkfsError::PathChanged { at });
        }
        Ok(())
    }
}

/// The device number, if the path itself, not followed, is a block device.
pub(crate) fn block_number(path: &Path) -> Option<u64> {
    let named = fs::symlink_metadata(path).ok()?;
    named.file_type().is_block_device().then(|| named.rdev())
}

/// Checks the device and opens it for reading and writing, without a claim.
pub(crate) fn open_new_device(
    file: &NewWriteFile,
    sys_block: &Path,
    mounts: &Path,
) -> Result<File, MkfsError> {
    let named = fs::symlink_metadata(&file.path).map_err(io("look at the device path"))?;
    check_node(file, &named)?;
    check_not_partition(sys_block, file.major, file.minor)?;
    let table = fs::read_to_string(mounts).map_err(io("read the mount table"))?;
    check_not_mounted(&table, file.major, file.minor)?;
    // The claim is given up again here, so that mke2fs can take its own.
    drop(claim(file)?);
    let device = OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(&file.path)
        .map_err(io("open the device"))?;
    check_node(file, &device.metadata().map_err(io("look at the device"))?)?;
    check_size(&device, file.size_bytes)?;
    Ok(device)
}

/// Opens with `O_EXCL`, which the kernel refuses for a device that is mounted
/// or held by another user.
fn claim(file: &NewWriteFile) -> Result<File, MkfsError> {
    OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_EXCL | libc::O_NOFOLLOW)
        .open(&file.path)
        .map_err(|source| match source.raw_os_error() {
            Some(libc::EBUSY) => MkfsError::Claimed,
            _ => io("claim the device")(source),
        })
}

pub(crate) fn check_request(file: &NewWriteFile) -> Result<(), MkfsError> {
    let name = format!("ublkb{}", file.device_id);
    if file.path.file_name() != Some(name.as_ref()) {
        return Err(MkfsError::Name {
            path: file.path.clone(),
            device_id: file.device_id,
        });
    }
    if file.size_bytes == 0 || !file.size_bytes.is_multiple_of(4096) {
        return Err(MkfsError::SizeNotBlocks {
            size_bytes: file.size_bytes,
        });
    }
    Ok(())
}

/// `metadata` must not have followed a link.
fn check_node(file: &NewWriteFile, metadata: &fs::Metadata) -> Result<(), MkfsError> {
    if metadata.file_type().is_symlink() {
        return Err(MkfsError::SymbolicLink(file.path.clone()));
    }
    if !metadata.file_type().is_block_device() {
        return Err(MkfsError::NotBlockDevice(file.path.clone()));
    }
    check_number(file, metadata.rdev())
}

fn check_number(file: &NewWriteFile, device: u64) -> Result<(), MkfsError> {
    let (major, minor) = (libc::major(device), libc::minor(device));
    if (major, minor) != (file.major, file.minor) {
        return Err(MkfsError::WrongDeviceNumber { major, minor });
    }
    Ok(())
}

fn check_not_partition(sys_block: &Path, major: u32, minor: u32) -> Result<(), MkfsError> {
    let device = sys_block.join(format!("{major}:{minor}"));
    // A missing directory must not read as "no partition file".
    fs::metadata(&device).map_err(io("find the device in sysfs"))?;
    match device.join("partition").try_exists() {
        Ok(false) => Ok(()),
        Ok(true) => Err(MkfsError::Partition),
        Err(source) => Err(io("ask sysfs about a partition")(source)),
    }
}

fn check_not_mounted(table: &str, major: u32, minor: u32) -> Result<(), MkfsError> {
    let number = format!("{major}:{minor}");
    let mounted = table
        .lines()
        .any(|line| line.split_ascii_whitespace().nth(2) == Some(number.as_str()));
    if mounted {
        return Err(MkfsError::Mounted);
    }
    Ok(())
}

fn check_size(mut device: &File, wanted: u64) -> Result<(), MkfsError> {
    let found = device
        .seek(SeekFrom::End(0))
        .map_err(io("measure the device"))?;
    device
        .seek(SeekFrom::Start(0))
        .map_err(io("rewind the device"))?;
    if found != wanted {
        return Err(MkfsError::WrongSize { found, wanted });
    }
    Ok(())
}

#[cfg(test)]
mod tests;
