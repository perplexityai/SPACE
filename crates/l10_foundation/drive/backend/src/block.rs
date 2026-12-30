//! A drive whose endpoint is a block device that something else serves.

use std::fs::{self, File, Metadata};
use std::io::{self, Seek as _, SeekFrom};
use std::os::fd::{AsFd as _, AsRawFd as _, BorrowedFd};
use std::os::unix::fs::{FileTypeExt as _, MetadataExt as _};
use std::path::{Path, PathBuf};

use nix::errno::Errno;
use pplx_space_byte_size::DiskSize;
use pplx_space_nofollow_fs::contained_copy::{ContainedCopyError, open_contained};

use crate::{Attachment, DriveBackend, DriveError};

// BLKROGET is declared with `_IO` in `linux/fs.h` but writes an `int`.
nix::ioctl_read_bad!(
    blkroget,
    nix::request_code_none!(0x12, 94),
    nix::libc::c_int
);

/// The drive of one block device, held open for reading only: its bytes go to
/// it from the hypervisor, never from this value. A sync through the
/// descriptor still makes them durable.
///
/// Whether the drive is read-only is what the kernel says of the device when
/// it is pinned. A read-only drive grows by nothing and has nothing to flush.
pub struct BlockDrive {
    root: PathBuf,
    path: PathBuf,
    kernel: Kernel,
    pin: Option<Pin>,
}

/// What this value asks the kernel. A test cannot make a block device, so it
/// answers in its place.
#[derive(Clone, Copy)]
struct Kernel {
    /// Opens the node at `path` beneath `root`.
    open: fn(&Path, &Path) -> Result<File, DriveError>,
    /// The device number, when the file is a block device.
    number: fn(&Metadata) -> Option<u64>,
    read_only: fn(&File) -> io::Result<bool>,
    sync: fn(&File) -> io::Result<()>,
}

struct Pin {
    file: File,
    node: Node,
    attachment: Attachment,
    flush_failed: bool,
}

/// Which node, and which device it leads to.
#[derive(Clone, Copy, PartialEq, Eq)]
struct Node {
    file_system: u64,
    inode: u64,
    device: u64,
}

impl BlockDrive {
    /// `path` is the device node itself, beneath `root` (`/dev`), with no
    /// link on the way.
    pub fn new(root: PathBuf, path: PathBuf) -> Self {
        Self::over(
            root,
            path,
            Kernel {
                open: |root, path| open_contained(root, path).map_err(walk_error),
                number: |found| found.file_type().is_block_device().then(|| found.rdev()),
                read_only: device_read_only,
                sync: File::sync_all,
            },
        )
    }

    fn over(root: PathBuf, path: PathBuf, kernel: Kernel) -> Self {
        Self {
            root,
            path,
            kernel,
            pin: None,
        }
    }

    fn open(&self) -> Result<(File, Node, u64), DriveError> {
        let file = (self.kernel.open)(&self.root, &self.path)?;
        let found = file.metadata().map_err(DriveError::Io)?;
        let device = (self.kernel.number)(&found).ok_or(DriveError::Unsafe)?;
        // A device node has no length; the end of the device is its size.
        let size = (&file).seek(SeekFrom::End(0)).map_err(DriveError::Io)?;
        let node = Node {
            file_system: found.dev(),
            inode: found.ino(),
            device,
        };
        Ok((file, node, size))
    }
}

impl DriveBackend for BlockDrive {
    fn prepare(&mut self) -> Result<Attachment, DriveError> {
        if let Some(pin) = &self.pin {
            return Ok(pin.attachment.clone());
        }
        let (file, node, bytes) = self.open()?;
        let size = DiskSize::b(bytes).map_err(|_| DriveError::InvalidSize(bytes))?;
        let read_only = (self.kernel.read_only)(&file).map_err(DriveError::Io)?;
        // What the guest writes takes room on this host, up to the whole size.
        let growth_bytes = if read_only { 0 } else { bytes };
        let attachment = Attachment::new(self.path.clone(), size, read_only, growth_bytes)?;
        self.pin = Some(Pin {
            file,
            node,
            attachment: attachment.clone(),
            flush_failed: false,
        });
        Ok(attachment)
    }

    fn pinned(&self) -> Result<BorrowedFd<'_>, DriveError> {
        let pin = self.pin.as_ref().ok_or(DriveError::NotPrepared)?;
        Ok(pin.file.as_fd())
    }

    /// Besides what the trait says: fails with [`DriveError::Unavailable`]
    /// when the size is no longer the one `prepare` found, also when the
    /// device has grown, as [`FileDrive`](crate::file::FileDrive) does for its
    /// file. The attachment has the old size until `release` and `prepare`.
    /// Nothing is read from the device, since a read of a device whose server
    /// has stopped answering can hang. So a device that keeps its node and
    /// size while its I/O fails, as a `dm-flakey` device does in its down
    /// interval, passes.
    fn check(&self) -> Result<(), DriveError> {
        let pin = self.pin.as_ref().ok_or(DriveError::NotPrepared)?;
        let (_, node, size) = match self.open() {
            // The node is there and no device answers behind it.
            Err(DriveError::Io(error)) if error.raw_os_error() == Some(Errno::ENXIO as i32) => {
                return Err(unserved(&self.path, pin.node));
            }
            found => found?,
        };
        if node != pin.node {
            return Err(DriveError::Replaced);
        }
        // A device that was stopped has no size left.
        if size != pin.attachment.size().as_bytes() {
            return Err(DriveError::Unavailable);
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<(), DriveError> {
        let pin = self.pin.as_mut().ok_or(DriveError::NotPrepared)?;
        if pin.attachment.read_only() {
            return Ok(());
        }
        if pin.flush_failed {
            return Err(DriveError::FlushFailed);
        }
        if let Err(error) = (self.kernel.sync)(&pin.file) {
            pin.flush_failed = true;
            return Err(DriveError::Io(error));
        }
        Ok(())
    }

    fn release(&mut self) -> Result<(), DriveError> {
        self.pin = None;
        Ok(())
    }
}

fn device_read_only(file: &File) -> io::Result<bool> {
    let mut read_only = 0;
    // SAFETY: the descriptor is open for the whole call, and BLKROGET writes
    // one `int` to the pointer, which is valid for that.
    unsafe { blkroget(file.as_raw_fd(), &raw mut read_only) }?;
    Ok(read_only != 0)
}

/// What [`BlockDrive::check`] answers for a node that does not open for want
/// of a device. It looks at the node only, and follows no link at its name.
fn unserved(path: &Path, pinned: Node) -> DriveError {
    match fs::symlink_metadata(path) {
        Ok(found) if (found.dev(), found.ino()) == (pinned.file_system, pinned.inode) => {
            DriveError::Unavailable
        }
        Ok(_) => DriveError::Replaced,
        Err(error) if error.kind() == io::ErrorKind::NotFound => DriveError::Missing,
        Err(error) => DriveError::Io(error),
    }
}

fn walk_error(error: ContainedCopyError) -> DriveError {
    match error {
        ContainedCopyError::Escape { .. } => DriveError::Unsafe,
        ContainedCopyError::Io { source, .. } => match source.kind() {
            io::ErrorKind::NotFound => DriveError::Missing,
            io::ErrorKind::NotADirectory => DriveError::Unsafe,
            _ => DriveError::Io(source),
        },
    }
}

#[cfg(test)]
mod tests;
