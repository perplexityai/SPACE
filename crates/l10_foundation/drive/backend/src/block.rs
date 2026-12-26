//! A drive whose endpoint is a block device that something else serves.

use std::fs::{File, Metadata};
use std::io::{self, Seek as _, SeekFrom};
use std::os::fd::{AsFd as _, BorrowedFd};
use std::os::unix::fs::{FileTypeExt as _, MetadataExt as _};
use std::path::PathBuf;

use pplx_space_byte_size::DiskSize;
use pplx_space_nofollow_fs::contained_copy::{ContainedCopyError, open_contained};

use crate::{Attachment, DriveBackend, DriveError};

/// The drive of one block device, held open for reading only: its bytes go to
/// it from the hypervisor, never from this value. A sync through the
/// descriptor still makes them durable.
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
    /// The device number, when the file is a block device.
    number: fn(&Metadata) -> Option<u64>,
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
                number: |found| found.file_type().is_block_device().then(|| found.rdev()),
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
        let file = open_contained(&self.root, &self.path).map_err(walk_error)?;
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
        // What the guest writes takes room on this host, up to the whole size.
        let attachment = Attachment::new(self.path.clone(), size, false, bytes)?;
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

    fn check(&self) -> Result<(), DriveError> {
        let pin = self.pin.as_ref().ok_or(DriveError::NotPrepared)?;
        let (_, node, size) = self.open()?;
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
