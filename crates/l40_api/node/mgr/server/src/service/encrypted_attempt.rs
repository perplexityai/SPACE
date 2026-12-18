//! Encrypted composite identity for booted-disk checks.
//!
//! A composite is identified by what its loops read, not by any path: the
//! origin loop's backing file and the COW crypt device's loop backing file,
//! each as `(st_dev, st_ino)`. Every subvolume has its own `st_dev`, so a
//! composite over `instance/` never passes for one over a clone. The same
//! identity lets the jail's bound mapper node stand for the origin file it
//! boots from, which is what commit, adopt, capture and delete compare against.
use std::fs::File;
#[cfg(target_os = "linux")]
use std::path::{Path, PathBuf};

use tonic::Status;

use super::commit_exchange::{self, FileIdentity};

const ROOTFS: &str = "rootfs.ext4";
const COW: &str = super::encrypted_volumes::ROOTFS_COW_FILE;

/// What an encrypted composite reads: its origin and its COW's backing file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Backings {
    pub(super) origin: FileIdentity,
    pub(super) cow: FileIdentity,
}

impl Backings {
    /// Whether either backing is one of `directory`'s disk files.
    pub(super) fn matches_snapshot(&self, directory: &File) -> Result<bool, Status> {
        Ok(
            commit_exchange::file_identity(directory, ROOTFS)? == Some(self.origin)
                || commit_exchange::file_identity(directory, COW)? == Some(self.cow),
        )
    }
}

/// The backings of the encrypted composite whose device number is `rdev`,
/// read from sysfs: a `sbxroot-*` snapshot over one loop and its `-cow`
/// crypt device, which is over one loop. `None` for any other device,
/// including a warm-pool composite, whose COW is a bare loop.
pub(super) fn composite_backings(rdev: u64) -> std::io::Result<Option<Backings>> {
    #[cfg(target_os = "linux")]
    {
        let composite = sysfs_device(rdev);
        let Some(name) = dm_name(&composite)? else {
            return Ok(None);
        };
        if !name.starts_with("sbxroot-") {
            return Ok(None);
        }
        let cow_name = format!("{name}-cow");
        let (mut origin, mut crypt) = (Vec::new(), Vec::new());
        for slave in slaves(&composite)? {
            let device = Path::new("/sys/class/block").join(&slave);
            match dm_name(&device)? {
                Some(name) if name == cow_name => crypt.push(device),
                Some(_) => return Ok(None),
                None => origin.push(slave),
            }
        }
        let ([origin], [crypt]) = (origin.as_slice(), crypt.as_slice()) else {
            return Ok(None);
        };
        Ok(match (loop_backing(origin)?, crypt_backing(crypt)?) {
            (Some(origin), Some(cow)) => Some(Backings { origin, cow }),
            _ => None,
        })
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = rdev;
        Ok(None)
    }
}

/// The file a crypt device reads through its one loop, or `None` for any
/// other shape.
#[cfg(target_os = "linux")]
fn crypt_backing(crypt: &Path) -> std::io::Result<Option<FileIdentity>> {
    match slaves(crypt)?.as_slice() {
        [cow] => loop_backing(cow),
        _ => Ok(None),
    }
}

#[cfg(target_os = "linux")]
fn loop_backing(name: &str) -> std::io::Result<Option<FileIdentity>> {
    if !name.starts_with("loop") {
        return Ok(None);
    }
    crate::device_backing::loop_backing(&Path::new("/dev").join(name))
}

#[cfg(target_os = "linux")]
fn sysfs_device(rdev: u64) -> PathBuf {
    let (major, minor) = (nix::sys::stat::major(rdev), nix::sys::stat::minor(rdev));
    PathBuf::from(format!("/sys/dev/block/{major}:{minor}"))
}

#[cfg(target_os = "linux")]
fn dm_name(device: &Path) -> std::io::Result<Option<String>> {
    match std::fs::read_to_string(device.join("dm/name")) {
        Ok(name) => Ok(Some(name.trim().to_owned())),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

#[cfg(target_os = "linux")]
fn slaves(device: &Path) -> std::io::Result<Vec<String>> {
    std::fs::read_dir(device.join("slaves"))?
        .map(|entry| Ok(entry?.file_name().to_string_lossy().into_owned()))
        .collect()
}

/// The encrypted composite backing `stat`, when `stat` is a bound `sbxroot-*`
/// block device, or `None` for regular files and other device shapes.
pub(super) fn booted_composite(
    stat: &nix::sys::stat::FileStat,
) -> Result<Option<Backings>, Status> {
    #[cfg(target_os = "linux")]
    if stat.st_mode & libc::S_IFMT == libc::S_IFBLK {
        return composite_backings(stat.st_rdev).map_err(super::artifact_fs::error);
    }
    #[cfg(not(target_os = "linux"))]
    let _ = stat;
    Ok(None)
}

/// What a jail's bound rootfs boots from. A bound encrypted composite stands
/// for its origin file, so it compares equal to the `rootfs.ext4` it reads;
/// anything else is its own identity, as before.
pub(super) fn booted_identity(stat: &nix::sys::stat::FileStat) -> Result<FileIdentity, Status> {
    let own = (stat.st_dev, stat.st_ino);
    if let Some(backings) = booted_composite(stat)? {
        return Ok(backings.origin);
    }
    Ok(own)
}
