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

    /// Whether both backings live on btrfs subvolume `subvol_dev`.
    pub(super) fn all_on_subvolume(&self, subvol_dev: libc::dev_t) -> bool {
        self.origin.0 == subvol_dev && self.cow.0 == subvol_dev
    }
}

/// The backings of the encrypted composite `rdev` from sysfs (`sbxroot-*` over
/// one origin loop and a `-cow` crypt leg over one loop). Returns `Ok(None)`
/// only for a positively identified non-encrypted block device (no `dm/`,
/// non-`sbxroot-*` dm, or warm-pool `sbxroot-*` with two live bare loops);
/// missing/incomplete sysfs metadata or detached loops return `Err`.
#[cfg(target_os = "linux")]
pub(super) fn composite_backings(rdev: u64) -> std::io::Result<Option<Backings>> {
    composite_backings_in(Path::new("/sys"), rdev, loop_backing)
}

#[cfg(target_os = "linux")]
pub(super) fn composite_backings_in(
    sysfs: &Path,
    rdev: u64,
    mut read_loop: impl FnMut(&str, u64) -> std::io::Result<Option<FileIdentity>>,
) -> std::io::Result<Option<Backings>> {
    let composite = sysfs_device(sysfs, rdev);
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
            None => loops.push((slave, sysfs_rdev(&device)?)),
        }
    }
    match (loops.as_slice(), crypt.as_slice()) {
        ([(origin, origin_rdev)], [crypt]) => {
            let Some(origin) = read_loop(origin, *origin_rdev)? else {
                return Err(std::io::Error::other(format!(
                    "composite {name} origin loop has no backing"
                )));
            };
            let Some(cow) = crypt_backing(sysfs, crypt, &mut read_loop)? else {
                return Err(std::io::Error::other(format!(
                    "composite {name} crypt leg has no usable loop backing"
                )));
            };
            Ok(Some(Backings { origin, cow }))
        }
        ([(first, first_rdev), (second, second_rdev)], [])
            if read_loop(first, *first_rdev)?.is_some()
                && read_loop(second, *second_rdev)?.is_some() =>
        {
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
    sysfs: &Path,
    crypt: &Path,
    read_loop: &mut impl FnMut(&str, u64) -> std::io::Result<Option<FileIdentity>>,
) -> std::io::Result<Option<FileIdentity>> {
    match slaves(crypt)?.as_slice() {
        [cow] => {
            let rdev = sysfs_rdev(&sysfs.join("class/block").join(cow))?;
            read_loop(cow, rdev)
        }
        _ => Ok(None),
    }
}

#[cfg(target_os = "linux")]
fn sysfs_rdev(device: &Path) -> std::io::Result<u64> {
    let raw = std::fs::read_to_string(device.join("dev"))?;
    let (major, minor) = raw
        .trim()
        .split_once(':')
        .and_then(|(maj, min)| Some((maj.parse::<u64>().ok()?, min.parse::<u64>().ok()?)))
        .ok_or_else(|| {
            std::io::Error::other(format!("invalid sysfs dev in {}", device.display()))
        })?;
    Ok(nix::sys::stat::makedev(major, minor))
}

#[cfg(target_os = "linux")]
fn loop_backing(name: &str, expected_rdev: u64) -> std::io::Result<Option<FileIdentity>> {
    if !name.starts_with("loop") || nix::sys::stat::major(expected_rdev) != 7 {
        return Ok(None);
    }
    crate::device_backing::loop_backing_with_rdev(&Path::new("/dev").join(name), expected_rdev)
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
