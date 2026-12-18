//! Encrypted composite identity for booted-disk checks.
use std::fs::File;
#[cfg(target_os = "linux")]
use std::path::{Path, PathBuf};

use tonic::Status;

use super::commit_exchange::{self, FileIdentity};

const ROOTFS: &str = "rootfs.ext4";
const COW: &str = super::encrypted_volumes::ROOTFS_COW_FILE;

/// Backing `(st_dev, st_ino)` pair for an encrypted composite's origin and COW loops.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Backings {
    pub(super) origin: FileIdentity,
    pub(super) cow: FileIdentity,
}

impl Backings {
    pub(super) fn matches_both(&self, dir: &File) -> Result<bool, Status> {
        let id = |n| commit_exchange::file_identity(dir, n);
        Ok(id(ROOTFS)? == Some(self.origin) && id(COW)? == Some(self.cow))
    }

    pub(super) fn matches_file(&self, file: FileIdentity) -> bool {
        file == self.origin || file == self.cow
    }

    pub(super) fn matches_subvolume(&self, dev: libc::dev_t) -> bool {
        self.origin.0 == dev || self.cow.0 == dev
    }

    pub(super) fn all_on_subvolume(&self, dev: libc::dev_t) -> bool {
        self.origin.0 == dev && self.cow.0 == dev
    }
}

/// Resolve encrypted composite `rdev` from sysfs (`sbxroot-*` over origin loop
/// and `-cow` crypt leg). `Ok(None)` only for positively non-encrypted devices;
/// incomplete sysfs metadata or detached loops return `Err`.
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
            Some(s) if s == cow_name => crypt.push(device),
            Some(other) => return Err(io_err(format!("unexpected dm slave {other} under {name}"))),
            None => loops.push((slave, sysfs_rdev(&device)?)),
        }
    }
    match (loops.as_slice(), crypt.as_slice()) {
        ([(origin, origin_rdev)], [crypt]) => {
            let origin = read_loop(origin, *origin_rdev)?
                .ok_or_else(|| io_err(format!("composite {name} origin loop has no backing")))?;
            let cow = crypt_backing(sysfs, crypt, &mut read_loop)?
                .ok_or_else(|| io_err(format!("composite {name} crypt leg has no loop backing")))?;
            Ok(Some(Backings { origin, cow }))
        }
        ([(a, a_rdev), (b, b_rdev)], [])
            if read_loop(a, *a_rdev)?.is_some() && read_loop(b, *b_rdev)?.is_some() =>
        {
            Ok(None)
        }
        _ => Err(io_err(format!("incomplete slave set for composite {name}"))),
    }
}

#[cfg(target_os = "linux")]
fn io_err(message: impl Into<String>) -> std::io::Error {
    std::io::Error::other(message.into())
}

#[cfg(target_os = "linux")]
fn crypt_backing(
    sysfs: &Path,
    crypt: &Path,
    read_loop: &mut impl FnMut(&str, u64) -> std::io::Result<Option<FileIdentity>>,
) -> std::io::Result<Option<FileIdentity>> {
    match slaves(crypt)?.as_slice() {
        [cow] => read_loop(cow, sysfs_rdev(&sysfs.join("class/block").join(cow))?),
        _ => Ok(None),
    }
}

#[cfg(target_os = "linux")]
fn sysfs_rdev(device: &Path) -> std::io::Result<u64> {
    let raw = std::fs::read_to_string(device.join("dev"))?;
    let (maj, min) = raw
        .trim()
        .split_once(':')
        .and_then(|(a, b)| Some((a.parse::<u64>().ok()?, b.parse::<u64>().ok()?)))
        .ok_or_else(|| io_err(format!("invalid sysfs dev in {}", device.display())))?;
    Ok(nix::sys::stat::makedev(maj, min))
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
    let (maj, min) = (nix::sys::stat::major(rdev), nix::sys::stat::minor(rdev));
    sysfs.join(format!("dev/block/{maj}:{min}"))
}

/// `<device>/dm/name`, or `Ok(None)` only when `<device>/dm` itself is absent.
#[cfg(target_os = "linux")]
fn dm_name(device: &Path) -> std::io::Result<Option<String>> {
    match std::fs::read_to_string(device.join("dm/name")) {
        Ok(name) => match name.trim() {
            "" => Err(io_err("empty dm/name in sysfs")),
            trimmed => Ok(Some(trimmed.to_owned())),
        },
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            match std::fs::metadata(device.join("dm")) {
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
                Ok(_) => Err(io_err("sysfs dm directory is missing name")),
                Err(e) => Err(e),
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

/// Encrypted composite backing `stat` when bound to `sbxroot-*`, else `None`.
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
