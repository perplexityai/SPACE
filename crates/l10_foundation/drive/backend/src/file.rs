//! A drive that is one sparse file on this host.
//!
//! Each drive has a directory of its own under a root that the caller
//! gives, and one file in it, [`DISK_FILE_NAME`]. [`FileDrive::create`]
//! makes the directory and the file; [`DriveBackend::prepare`] never does.
//!
//! The file is on this host only. When the host is lost, the drive's data
//! is lost with it, and only this host can attach the drive again.
//!
//! The caller's duties, besides those of [`DriveBackend`]:
//!
//! - Make the root, and keep it out of the reach of a guest.
//! - Compare [`Attachment::size`] with the size it expects. The size of a
//!   drive is the length of its file, as the size of a block device is the
//!   device's.
//! - Give the hypervisor's user access to the file: `create` makes it for
//!   its own user only.

use std::fs::{DirBuilder, File, Metadata};
use std::io;
use std::os::fd::{AsFd as _, BorrowedFd};
use std::os::unix::fs::{DirBuilderExt as _, MetadataExt as _};
use std::path::{Path, PathBuf};

use nix::errno::Errno;
use nix::fcntl::{OFlag, openat};
use nix::sys::stat::Mode;
use pplx_space_byte_size::DiskSize;
use pplx_space_nofollow_fs::contained_copy::{
    ContainedCopyError, open_contained, require_single_link_regular_file,
};

use crate::{Attachment, DriveBackend, DriveError, SECTOR_BYTES};

/// The name of a drive's file in the drive's directory.
pub const DISK_FILE_NAME: &str = "disk.img";

/// The longest file name, in bytes, that the file systems in use take.
const NAME_MAX_BYTES: usize = 255;

/// One drive kept as a sparse file at `<root>/<directory>/disk.img`.
#[derive(Debug)]
pub struct FileDrive {
    root: PathBuf,
    directory: PathBuf,
    path: PathBuf,
    read_only: bool,
    pin: Option<Pin>,
}

/// The file `prepare` checked, and what it found.
#[derive(Debug)]
struct Pin {
    file: File,
    device: u64,
    inode: u64,
    attachment: Attachment,
}

impl FileDrive {
    /// Names a drive and touches nothing on the host.
    ///
    /// `directory` is the drive's own directory under `root`: one name, not
    /// a path. Fails with [`DriveError::Unsafe`] when `root` is not absolute
    /// or `directory` is empty, `.`, `..`, longer than 255 bytes, or holds a
    /// `/` or a NUL.
    ///
    /// `read_only` is the caller's word. [`Attachment::read_only`] reports
    /// it, and [`DriveBackend::flush`] then does nothing.
    pub fn new(root: &Path, directory: &str, read_only: bool) -> Result<Self, DriveError> {
        let one_name = !directory.is_empty()
            && directory.len() <= NAME_MAX_BYTES
            && directory != "."
            && directory != ".."
            && !directory.contains(['/', '\0']);
        if !one_name || !root.is_absolute() {
            return Err(DriveError::Unsafe);
        }
        let directory = root.join(directory);
        Ok(Self {
            root: root.to_path_buf(),
            path: directory.join(DISK_FILE_NAME),
            directory,
            read_only,
            pin: None,
        })
    }

    /// Makes the drive's directory and its file of `size` bytes, all of it
    /// a hole, where they are absent, and returns once they are durable.
    ///
    /// It never makes the root. A file that is there keeps its length and
    /// its data, whatever `size` is, with one exception: a file of length
    /// zero holds no data and gets the size. So a `create` that a crash cut
    /// short is finished by the next one. A `create` that fails can leave
    /// the directory, the directory and a file of length zero, or the whole
    /// drive with a sync still to do; the next `create` does what is left.
    ///
    /// One `create` at a time works in a drive's directory. Another waits
    /// for it, in this process and in every other on the host, and then
    /// finds the file that the first one made.
    ///
    /// It does not tell whether it made the file. A caller that must put a
    /// file system on a new drive looks at the drive's content: a crash
    /// between `create` and that step leaves a file that is there and empty.
    ///
    /// Fails with [`DriveError::InvalidSize`] before it touches the host
    /// unless `size` is a multiple of [`SECTOR_BYTES`], with
    /// [`DriveError::Missing`] when the root is absent, and with
    /// [`DriveError::Unsafe`] for what `prepare` refuses with it.
    pub fn create(&self, size: DiskSize) -> Result<(), DriveError> {
        if !size.as_bytes().is_multiple_of(SECTOR_BYTES) {
            return Err(DriveError::InvalidSize(size.as_bytes()));
        }
        let directory = match self.open_directory() {
            Err(DriveError::Missing) => {
                match DirBuilder::new().mode(0o700).create(&self.directory) {
                    // Another `create` can have made it since the open.
                    Err(error) if error.kind() != io::ErrorKind::AlreadyExists => {
                        return Err(io_error(error));
                    }
                    _ => {}
                }
                self.open_directory()?
            }
            other => other?,
        };
        // One `create` at a time in the directory, so that the length read
        // below is still the file's when the file gets its size. Held until
        // the directory closes.
        directory.lock().map_err(DriveError::Io)?;
        // From the directory's descriptor, so that a link put at the
        // directory's name after the walk cannot move the file.
        let flags = OFlag::O_RDWR
            | OFlag::O_CREAT
            | OFlag::O_NOFOLLOW
            | OFlag::O_NONBLOCK
            | OFlag::O_CLOEXEC;
        let file = openat(
            &directory,
            DISK_FILE_NAME,
            flags,
            Mode::S_IRUSR | Mode::S_IWUSR,
        )
        .map(File::from)
        .map_err(|errno| match errno {
            // The name is a symbolic link, a directory, or a socket.
            Errno::ELOOP | Errno::EISDIR | Errno::ENXIO => DriveError::Unsafe,
            errno => DriveError::Io(errno.into()),
        })?;
        let metadata = self.checked_metadata(&file)?;
        if metadata.len() == 0 {
            file.set_len(size.as_bytes()).map_err(DriveError::Io)?;
        }
        file.sync_all().map_err(DriveError::Io)?;
        sync_directory(&directory).map_err(DriveError::Io)?;
        // Each time, not only when this call made the directory: a call
        // that made it and stopped before this sync has no later call that
        // knows of it.
        File::open(&self.root)
            .and_then(|root| sync_directory(&root))
            .map_err(DriveError::Io)?;
        Ok(())
    }

    /// Opens a path under the root with the walk that every backend shares.
    fn open_beneath_root(&self, path: &Path) -> Result<File, DriveError> {
        open_contained(&self.root, path).map_err(walk_error)
    }

    fn open_directory(&self) -> Result<File, DriveError> {
        let directory = self.open_beneath_root(&self.directory)?;
        if !directory.metadata().map_err(DriveError::Io)?.is_dir() {
            return Err(DriveError::Unsafe);
        }
        Ok(directory)
    }

    /// Refuses `file` unless it is a regular file with one name at most.
    fn checked_metadata(&self, file: &File) -> Result<Metadata, DriveError> {
        require_single_link_regular_file(&self.root, &self.path, file).map_err(walk_error)
    }
}

impl DriveBackend for FileDrive {
    /// Fails with [`DriveError::InvalidSize`], which carries the length
    /// found, when the file's length is zero or not a multiple of
    /// [`SECTOR_BYTES`].
    ///
    /// [`Attachment::growth_bytes`] is the whole size for a writable drive
    /// and 0 for a read-only one. It does not subtract the blocks the file
    /// has: a file system can change that count with no write to the file,
    /// and an unchanged drive must give an equal attachment.
    fn prepare(&mut self) -> Result<Attachment, DriveError> {
        if let Some(pin) = &self.pin {
            return Ok(pin.attachment.clone());
        }
        let file = self.open_beneath_root(&self.path)?;
        let metadata = self.checked_metadata(&file)?;
        let length = metadata.len();
        let size = DiskSize::b(length).map_err(|_| DriveError::InvalidSize(length))?;
        let growth_bytes = if self.read_only { 0 } else { length };
        let attachment = Attachment::new(self.path.clone(), size, self.read_only, growth_bytes)?;
        self.pin = Some(Pin {
            file,
            device: metadata.dev(),
            inode: metadata.ino(),
            attachment: attachment.clone(),
        });
        Ok(attachment)
    }

    /// The descriptor is read-only, also on a writable drive: it is for
    /// binding the file where the hypervisor opens it, not for I/O.
    fn pinned(&self) -> Result<BorrowedFd<'_>, DriveError> {
        let pin = self.pin.as_ref().ok_or(DriveError::NotPrepared)?;
        Ok(pin.file.as_fd())
    }

    /// Besides what the trait says: fails with [`DriveError::Unsafe`] when
    /// a symbolic link is on the way, a socket is at the file's name or
    /// the file has got a second name, and with
    /// [`DriveError::Unavailable`] when its length is no longer the size
    /// `prepare` found.
    fn check(&self) -> Result<(), DriveError> {
        let pin = self.pin.as_ref().ok_or(DriveError::NotPrepared)?;
        let found = self
            .open_beneath_root(&self.path)?
            .metadata()
            .map_err(DriveError::Io)?;
        // The pin keeps the file's inode number from being used again.
        if (found.dev(), found.ino()) != (pin.device, pin.inode) {
            return Err(DriveError::Replaced);
        }
        if found.nlink() > 1 {
            return Err(DriveError::Unsafe);
        }
        if found.len() != pin.attachment.size().as_bytes() {
            return Err(DriveError::Unavailable);
        }
        Ok(())
    }

    /// Syncs the pinned file, data and metadata, whatever the path leads to
    /// now.
    fn flush(&mut self) -> Result<(), DriveError> {
        let pin = self.pin.as_ref().ok_or(DriveError::NotPrepared)?;
        if self.read_only {
            return Ok(());
        }
        pin.file.sync_all().map_err(DriveError::Io)
    }

    fn release(&mut self) -> Result<(), DriveError> {
        self.pin = None;
        Ok(())
    }
}

fn walk_error(error: ContainedCopyError) -> DriveError {
    match error {
        ContainedCopyError::Escape { .. } => DriveError::Unsafe,
        ContainedCopyError::Io { source, .. } => io_error(source),
    }
}

fn io_error(error: io::Error) -> DriveError {
    // The name is a socket: the open itself refuses it.
    if error.raw_os_error() == Some(Errno::ENXIO as i32) {
        return DriveError::Unsafe;
    }
    match error.kind() {
        io::ErrorKind::NotFound => DriveError::Missing,
        // A name on the way is not a directory. A symbolic link at the
        // root's own name answers the same way, so this cannot be told
        // from it.
        io::ErrorKind::NotADirectory => DriveError::Unsafe,
        _ => DriveError::Io(error),
    }
}

#[cfg(test)]
thread_local! {
    /// The directories that [`sync_directory`] synced on this thread, each
    /// as its device and its inode, in order. A test takes the list.
    static SYNCED_DIRECTORIES: std::cell::RefCell<Vec<(u64, u64)>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// Syncs a directory. Every sync of a directory goes through here, so
/// that a test can tell which directories a call synced.
fn sync_directory(directory: &File) -> io::Result<()> {
    directory.sync_all()?;
    #[cfg(test)]
    {
        let metadata = directory.metadata()?;
        SYNCED_DIRECTORIES.with_borrow_mut(|synced| synced.push((metadata.dev(), metadata.ino())));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
