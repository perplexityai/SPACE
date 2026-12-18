//! Encrypted composite identity for booted-disk checks.
//!
//! A composite is identified by what its loops read, not by any path: the
//! origin loop's backing file and the COW crypt device's loop backing file,
//! each as `(st_dev, st_ino)`. Every subvolume has its own `st_dev`, so a
//! composite over `instance/` never passes for one over a clone. The same
//! identity lets the jail's bound mapper node stand for the disk files it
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
    /// Whether `directory` holds both backing files of this composite: its
    /// `rootfs.ext4` matches `origin` and its `cow.luks` matches `cow`.
    pub(super) fn matches_both(&self, directory: &File) -> Result<bool, Status> {
        Ok(
            commit_exchange::file_identity(directory, ROOTFS)? == Some(self.origin)
                && commit_exchange::file_identity(directory, COW)? == Some(self.cow),
        )
    }

    /// Whether `file` is either backing file of this composite.
    pub(super) fn matches_file(&self, file: FileIdentity) -> bool {
        file == self.origin || file == self.cow
    }

    /// Whether either backing lives on btrfs subvolume `subvol_dev`.
    pub(super) fn matches_subvolume(&self, subvol_dev: libc::dev_t) -> bool {
        self.origin.0 == subvol_dev || self.cow.0 == subvol_dev
    }
}

/// The backings of the encrypted composite whose device number is `rdev`,
/// read from sysfs: a `sbxroot-*` snapshot over one loop and its `-cow`
/// crypt device, which is over one loop.
///
/// Returns `Ok(None)` only for a positively identified non-encrypted block
/// device: a sysfs block device with no `dm/` directory, a `dm` device whose
/// name doesn't start with `sbxroot-`, or a warm-pool `sbxroot-*` composite
/// whose two slaves are both live bare loops. Missing sysfs nodes, incomplete
/// `dm/` metadata, unexpected `sbxroot-*` slave shapes, or missing/detached
/// loop backings return `Err` so callers never mistake an unreadable device
/// for a plain non-composite file.
#[cfg(target_os = "linux")]
pub(super) fn composite_backings(rdev: u64) -> std::io::Result<Option<Backings>> {
    composite_backings_in(Path::new("/sys"), rdev, loop_backing)
}

#[cfg(target_os = "linux")]
pub(super) fn composite_backings_in(
    sysfs: &Path,
    rdev: u64,
    mut read_loop: impl FnMut(&str) -> std::io::Result<Option<FileIdentity>>,
) -> std::io::Result<Option<Backings>> {
    let composite = sysfs_device(sysfs, rdev);
    // Require the block device's sysfs directory itself to exist; if sysfs is
    // unavailable or the device disappeared, fail closed instead of returning
    // Ok(None).
    std::fs::metadata(&composite)?;
    let Some(name) = dm_name(&composite)? else {
        return Ok(None);
    };
    if !name.starts_with("sbxroot-") {
        return Ok(None);
    }
    let cow_name = format!("{name}-cow");
    let (mut loops, mut crypt) = (Vec::new(), Vec::new());
    for slave in slaves(&composite)? {
        let device = sysfs.join("class/block").join(&slave);
        std::fs::metadata(&device)?;
        match dm_name(&device)? {
            Some(slave_name) if slave_name == cow_name => crypt.push(device),
            Some(other) => {
                return Err(std::io::Error::other(format!(
                    "unexpected dm slave {other} under composite {name}"
                )));
            }
            None => loops.push(slave),
        }
    }
    match (loops.as_slice(), crypt.as_slice()) {
        ([origin], [crypt]) => {
            let Some(origin) = read_loop(origin)? else {
                return Err(std::io::Error::other(format!(
                    "composite {name} origin loop has no backing"
                )));
            };
            let Some(cow) = crypt_backing(crypt, &mut read_loop)? else {
                return Err(std::io::Error::other(format!(
                    "composite {name} crypt leg has no usable loop backing"
                )));
            };
            Ok(Some(Backings { origin, cow }))
        }
        // Positively identified warm-pool composite: two live bare loops and
        // no dm-crypt `-cow` leg.
        ([first, second], []) if read_loop(first)?.is_some() && read_loop(second)?.is_some() => {
            Ok(None)
        }
        _ => Err(std::io::Error::other(format!(
            "incomplete or unrecognized slave set for composite {name}"
        ))),
    }
}

/// The file a crypt device reads through its one loop, or `None` for any
/// other shape.
#[cfg(target_os = "linux")]
fn crypt_backing(
    crypt: &Path,
    read_loop: &mut impl FnMut(&str) -> std::io::Result<Option<FileIdentity>>,
) -> std::io::Result<Option<FileIdentity>> {
    match slaves(crypt)?.as_slice() {
        [cow] => read_loop(cow),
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
fn sysfs_device(sysfs: &Path, rdev: u64) -> PathBuf {
    let (major, minor) = (nix::sys::stat::major(rdev), nix::sys::stat::minor(rdev));
    sysfs.join(format!("dev/block/{major}:{minor}"))
}

/// Read `<device>/dm/name`. Returns `Ok(None)` only when `<device>/dm` itself
/// is absent (positively a non-dm block device). A missing `dm/name` inside an
/// existing `dm/` directory or any other I/O error fails closed.
#[cfg(target_os = "linux")]
fn dm_name(device: &Path) -> std::io::Result<Option<String>> {
    match std::fs::read_to_string(device.join("dm/name")) {
        Ok(name) => {
            let trimmed = name.trim();
            if trimmed.is_empty() {
                return Err(std::io::Error::other("empty dm/name in sysfs"));
            }
            Ok(Some(trimmed.to_owned()))
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            match std::fs::metadata(device.join("dm")) {
                Err(dm_err) if dm_err.kind() == std::io::ErrorKind::NotFound => Ok(None),
                Ok(_) => Err(std::io::Error::other("sysfs dm directory is missing name")),
                Err(dm_err) => Err(dm_err),
            }
        }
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
/// block device, or `None` for regular files and positively identified
/// non-encrypted block devices.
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
/// for its origin file, so legacy single-identity callers compare against the
/// `rootfs.ext4` it reads; anything else is its own identity.
pub(super) fn booted_identity(stat: &nix::sys::stat::FileStat) -> Result<FileIdentity, Status> {
    let own = (stat.st_dev, stat.st_ino);
    if let Some(backings) = booted_composite(stat)? {
        return Ok(backings.origin);
    }
    Ok(own)
}
