//! Btrfs UAPI operations on pinned objects. The CLI canonicalizes operands and
//! therefore cannot preserve an open descriptor's identity through a mutation.
use std::ffi::OsStr;
use std::fs::File;
use std::io;

use crate::SubvolumeInfo;

#[cfg(target_os = "linux")]
use std::os::fd::AsRawFd;

mod extents;
#[cfg(target_os = "linux")]
mod send_signals;

pub use extents::{ExtentBytes, extent_bytes};

#[cfg(all(test, target_os = "linux"))]
mod tests;

pub fn is_subvolume(directory: &File) -> io::Result<bool> {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::MetadataExt;
        Ok(directory.metadata()?.ino() == 256
            && nix::sys::statfs::fstatfs(directory)?.filesystem_type()
                == nix::sys::statfs::BTRFS_SUPER_MAGIC)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = directory;
        Ok(false)
    }
}

/// Whether `file` is on a btrfs filesystem, where [`create`] makes a subvolume
/// rather than a plain directory.
pub fn is_on_btrfs(file: &File) -> io::Result<bool> {
    #[cfg(target_os = "linux")]
    {
        Ok(nix::sys::statfs::fstatfs(file)?.filesystem_type()
            == nix::sys::statfs::BTRFS_SUPER_MAGIC)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = file;
        Ok(false)
    }
}

/// Creates `name` under `parent`: a subvolume when `parent` is on btrfs,
/// otherwise a directory with mode 0700. Rejects a `name` that is not a single
/// path component on either filesystem.
pub fn create(parent: &File, name: &OsStr) -> io::Result<()> {
    #[cfg(target_os = "linux")]
    if nix::sys::statfs::fstatfs(parent)?.filesystem_type() == nix::sys::statfs::BTRFS_SUPER_MAGIC {
        return create_subvolume(parent, name);
    }

    single_component(name)?;
    nix::sys::stat::mkdirat(
        parent,
        name,
        nix::sys::stat::Mode::from_bits_truncate(0o700),
    )?;
    Ok(())
}

/// Creates subvolume `name` under `parent`. Rejects a `name` that is not a
/// single path component.
#[cfg(target_os = "linux")]
pub fn create_subvolume(parent: &File, name: &OsStr) -> io::Result<()> {
    let mut args = VolumeArgs::new(name)?;
    // SAFETY: VolumeArgs has the SUBVOL_CREATE_V2 layout; parent and args
    // remain live for the synchronous call.
    ioctl_result(unsafe { libc::ioctl(parent.as_raw_fd(), 0x5000_9418, &mut args) })
}

/// Snapshots subvolume `source` as `name` under `parent`, read-only when
/// `readonly` is set. Rejects a `name` that is not a single path component.
pub fn snapshot(source: &File, parent: &File, name: &OsStr, readonly: bool) -> io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        let mut args = VolumeArgs::new(name)?;
        args.fd = i64::from(source.as_raw_fd());
        args.flags = if readonly { 2 } else { 0 };
        // SAFETY: VolumeArgs has the SNAP_CREATE_V2 layout; both descriptors
        // remain borrowed until the kernel finishes the snapshot.
        ioctl_result(unsafe { libc::ioctl(parent.as_raw_fd(), 0x5000_9417, &mut args) })
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (source, parent, name, readonly);
        Err(io::ErrorKind::Unsupported.into())
    }
}

/// The tree ID and UUIDs of `directory`, which must be a subvolume root. A nil
/// UUID reads as `None`.
pub fn info(directory: &File) -> io::Result<(u64, SubvolumeInfo)> {
    #[cfg(target_os = "linux")]
    {
        if !is_subvolume(directory)? {
            return Err(io::Error::other("not a btrfs subvolume root"));
        }
        let mut args = Info::default();
        // SAFETY: Info is the complete writable GET_SUBVOL_INFO buffer.
        ioctl_result(unsafe {
            libc::ioctl(directory.as_raw_fd(), 0x81f8_943cu32 as _, &mut args)
        })?;
        let uuid = |bytes| {
            let id = uuid::Uuid::from_bytes(bytes);
            (!id.is_nil()).then_some(id)
        };
        Ok((
            args.treeid,
            SubvolumeInfo {
                uuid: uuid(args.uuid),
                parent_uuid: uuid(args.parent_uuid),
                received_uuid: uuid(args.received_uuid),
            },
        ))
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = directory;
        Err(io::ErrorKind::Unsupported.into())
    }
}

/// The subvolume that holds a file, and when that subvolume began.
#[cfg(target_os = "linux")]
struct Subvolume {
    treeid: u64,
    otransid: u64,
    snapshot: bool,
}

#[cfg(target_os = "linux")]
impl Subvolume {
    /// The first generation whose writes belong to this subvolume. A fresh
    /// subvolume can be written in its creation transaction; a snapshot is
    /// taken while that transaction commits, so data from it was inherited.
    fn origin_generation(&self) -> u64 {
        self.otransid + u64::from(self.snapshot)
    }
}

/// GET_SUBVOL_INFO on any descriptor reports the subvolume containing it.
#[cfg(target_os = "linux")]
fn subvolume_of(file: &File) -> io::Result<Subvolume> {
    let mut args = Info::default();
    // SAFETY: Info is the complete writable GET_SUBVOL_INFO buffer.
    ioctl_result(unsafe { libc::ioctl(file.as_raw_fd(), 0x81f8_943cu32 as _, &mut args) })?;
    Ok(Subvolume {
        treeid: args.treeid,
        otransid: args.transids[1],
        snapshot: args.parent_uuid != [0; 16],
    })
}

pub fn is_readonly(directory: &File) -> io::Result<bool> {
    #[cfg(target_os = "linux")]
    {
        let mut flags: u64 = 0;
        // SAFETY: GETFLAGS writes one u64 into this live buffer.
        ioctl_result(unsafe {
            libc::ioctl(directory.as_raw_fd(), 0x8008_9419u32 as _, &mut flags)
        })?;
        Ok(flags & 2 != 0)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = directory;
        Err(io::ErrorKind::Unsupported.into())
    }
}

/// Sets or clears the subvolume's read-only flag. Clearing it also clears the
/// subvolume's received UUID.
pub fn set_readonly(directory: &File, readonly: bool) -> io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        let mut flags: u64 = 0;
        // SAFETY: GETFLAGS writes one u64 into this live buffer.
        ioctl_result(unsafe {
            libc::ioctl(directory.as_raw_fd(), 0x8008_9419u32 as _, &mut flags)
        })?;
        let next = if readonly { flags | 2 } else { flags & !2 };
        if flags != next {
            flags = next;
            // SAFETY: SETFLAGS reads one u64 from this live buffer.
            ioctl_result(unsafe { libc::ioctl(directory.as_raw_fd(), 0x4008_941a, &flags) })?;
        }
        // Also finish an interrupted transition whose flag changed but whose
        // UUID clear failed. Stamping requires the subvolume to be writable.
        if !readonly && info(directory)?.1.received_uuid.is_some() {
            stamp(directory, uuid::Uuid::nil())?;
        }
        Ok(())
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (directory, readonly);
        Err(io::ErrorKind::Unsupported.into())
    }
}

/// Sets the subvolume's received UUID. The subvolume must be writable.
pub fn stamp(directory: &File, uuid: uuid::Uuid) -> io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        crate::set_received_uuid_on_fd(directory, uuid).map_err(Into::into)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (directory, uuid);
        Err(io::ErrorKind::Unsupported.into())
    }
}

/// Writes an incremental protocol v1 send stream of `source` against `parent`,
/// its only clone source, to `output`. Blocks the calling thread until the
/// kernel finishes the send; dropping whatever waits for the result does not
/// stop it. Sending to a pipe whose read end is closed fails.
///
/// When `output` is not a regular file, every signal the calling thread can
/// block except SIGSEGV, SIGBUS, SIGILL, SIGFPE, SIGTRAP and SIGSYS is blocked
/// on that thread until the ioctl returns. SIGKILL and SIGSTOP cannot be
/// blocked, and neither can a cgroup freeze: a stop or freeze while `output`
/// is full can still make the kernel restart the send and append a second
/// stream, which [`crate::send_stream`] detects.
pub fn send(parent: &File, source: &File, output: &File) -> io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        let parent_id = info(parent)?.0;
        #[repr(C)]
        struct SendArgs {
            send_fd: i64,
            clone_count: u64,
            clones: *const u64,
            parent: u64,
            flags: u64,
            version: u32,
            reserved: [u8; 28],
        }
        let args = SendArgs {
            send_fd: i64::from(output.as_raw_fd()),
            clone_count: 1,
            clones: &parent_id,
            parent: parent_id,
            flags: 0,
            version: 0,
            reserved: [0; 28],
        };
        // Protocol v1 is the existing portable stream, with a complete header
        // and end marker. The sole clone parent remains pinned throughout.
        let signals = if !output.metadata()?.is_file() {
            Some(send_signals::BlockedSignals::new()?)
        } else {
            None
        };
        // SAFETY: SendArgs matches SEND's UAPI; its clone pointer references
        // parent_id and all three descriptors stay borrowed through the call.
        let result = ioctl_result(unsafe { libc::ioctl(source.as_raw_fd(), 0x4048_9426, &args) });
        // Capture errno before restoring the mask can run pending handlers.
        drop(signals);
        result
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (parent, source, output);
        Err(io::ErrorKind::Unsupported.into())
    }
}

#[cfg(target_os = "linux")]
fn ioctl_result(result: libc::c_int) -> io::Result<()> {
    if result == -1 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

#[cfg(target_os = "linux")]
#[repr(C)]
struct VolumeArgs {
    fd: i64,
    transid: u64,
    flags: u64,
    unused: [u64; 4],
    name: [u8; 4040],
}

#[cfg(target_os = "linux")]
impl VolumeArgs {
    fn new(name: &OsStr) -> io::Result<Self> {
        let bytes = single_component(name)?;
        let mut args = Self {
            fd: 0,
            transid: 0,
            flags: 0,
            unused: [0; 4],
            name: [0; 4040],
        };
        args.name
            .get_mut(..bytes.len())
            .ok_or(io::ErrorKind::InvalidInput)?
            .copy_from_slice(bytes);
        Ok(args)
    }
}

/// The bytes of `name` when it is a single path component a subvolume can
/// take, and `InvalidInput` otherwise.
fn single_component(name: &OsStr) -> io::Result<&[u8]> {
    use std::os::unix::ffi::OsStrExt;
    let bytes = name.as_bytes();
    if bytes.is_empty()
        || bytes.len() > 255
        || bytes.contains(&b'/')
        || bytes.contains(&0)
        || matches!(bytes, b"." | b"..")
    {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    Ok(bytes)
}

#[cfg(target_os = "linux")]
#[derive(Default)]
#[repr(C)]
struct Info {
    treeid: u64,
    name: [u64; 32],
    parent_id: u64,
    dirid: u64,
    generation: u64,
    flags: u64,
    uuid: [u8; 16],
    parent_uuid: [u8; 16],
    received_uuid: [u8; 16],
    // ctransid, otransid, stransid, rtransid.
    transids: [u64; 4],
    times: [u64; 8],
    reserved: [u64; 8],
}

#[cfg(target_os = "linux")]
const _: () = {
    assert!(std::mem::size_of::<VolumeArgs>() == 4096);
    assert!(std::mem::size_of::<Info>() == 504);
};
