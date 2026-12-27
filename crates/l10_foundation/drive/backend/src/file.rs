//! A drive that is one sparse file on this host.
//!
//! Each drive has a directory of its own under a root that the caller
//! gives, and one file in it, [`DISK_FILE_NAME`]. [`FileDrive::create`]
//! makes the directory and the file; [`DriveBackend::prepare`] never does.
//! Beside the file is the drive's save counter, [`SAVE_COUNTER_FILE_NAME`].
//! A write of the counter makes the new one at
//! [`SAVE_COUNTER_TEMPORARY_NAME`] first.
//! [`FileDrive::retire`] takes all three away, and first writes a record
//! under [`RETIRED_DIRECTORY_NAME`] that stays: the drive's name is then
//! used up on this host. [`FileDrive::discard`] takes away a drive that
//! was never attached and leaves its name free. [`FileDrive::lock`] gives
//! the drive's lock, which is on a file under [`KEPT_DIRECTORY_NAME`] that
//! stays in both cases.
//!
//! The file is on this host only. When the host is lost, the drive's data
//! is lost with it, and only this host can attach the drive again.
//!
//! A drive can have points: clones of its file, each kept beside it under
//! a name of the caller. [`FileDrive::take_point`] takes one,
//! [`FileDrive::put_point_back`] makes the drive's file a clone of one,
//! [`FileDrive::drop_point`] removes one and [`FileDrive::points`] lists
//! them. A clone is made at [`POINT_TEMPORARY_NAME`] first. The file
//! system of the root must be one that can clone a file: on another, a
//! take and a put back fail, and no bytes are copied in their place. A put
//! back is marked in extended attributes of the file, so it needs a file
//! system that keeps user attributes. While a put back is pending, the
//! drive is not served, and its counter is neither raised nor checked: see
//! [`FileDrive::pending_put_back`]. A pending put back has no abort, and
//! whoever can write the drive's file can set its marks: see the limits of
//! [`FileDrive::put_point_back`].
//! On a drive with no point and no clone of a put back, a pending mark
//! counts for nothing: the drive is served and its counter raised.
//!
//! The caller's duties, besides those of [`DriveBackend`]:
//!
//! - Make the root, and keep it out of the reach of a guest.
//! - Keep nothing of its own at [`DISK_FILE_NAME`], at
//!   [`SAVE_COUNTER_FILE_NAME`] or at [`SAVE_COUNTER_TEMPORARY_NAME`] in
//!   the drive's directory: the three names are the backend's. Each write
//!   of the counter removes a file that is at the last one.
//! - Keep nothing of its own at [`POINT_TEMPORARY_NAME`] or at a name of
//!   the form `point-<name>~<identity>.img` there either: those are the
//!   backend's too. Each take of a point
//!   removes a file that is at the first one, and each put back removes it
//!   or uses the clone that it kept there.
//! - Compare [`Attachment::size`] with the size it expects. The size of a
//!   drive is the length of its file, as the size of a block device is the
//!   device's.
//! - Give the hypervisor's user access to the file: `create` makes it for
//!   its own user only.
//! - Hold the drive's lock for each `create`, raise of the counter,
//!   `retire` and `discard`, and for each call on a point. They take none
//!   of their own.
//! - Leave the root and the drive's kept directory in their places while
//!   a lock is held: put neither aside and replace neither. Each of those
//!   calls refuses a lock whose directory is not at its path when the
//!   call starts. A swap after that look is the host's own act, and is not
//!   seen.
//! - Use no directory inside a root as a root of its own: the names of
//!   the two would then meet.
//! - Make the name [`ATTACHED_ONCE_FILE_NAME`] in the drive's directory,
//!   durably and with the drive's lock held, before the first guest runs
//!   on the drive, and `discard` no drive that a snapshot holds. A drive
//!   made again after a `discard` starts its counter at zero.
//! - Let no guest run on the file while it retires the drive, and attach
//!   the file to one guest at a time. Nothing here knows of a guest.
//! - For the points: take one while no guest writes to the file. Let no
//!   guest run on the file while it puts one back, and attach the file
//!   again from its path after that. Record the save counter before a
//!   put back and give it that number, also on a repeat. Write the number
//!   that the put back returns into its record of the save, durably, before it loads the
//!   save. Give the hypervisor's user access to the file again then. Drop
//!   the points of a drive before it retires the drive.
//! - Use a directory name for one drive that a guest ran on, ever. A
//!   retired name is refused. A name is free again after a `discard`,
//!   which is for a drive that no guest ran on. A name whose directory was
//!   taken away in another way is not refused either: a drive made again
//!   under it starts its counter at zero, and a snapshot of the old drive
//!   could then seem to fit the new file.

use std::ffi::OsStr;
use std::fs::{self, DirBuilder, File, Metadata};
use std::io;
use std::os::fd::{AsFd as _, BorrowedFd};
use std::os::unix::fs::{DirBuilderExt as _, MetadataExt as _};
use std::path::{Path, PathBuf};

use nix::errno::Errno;
use nix::fcntl::{OFlag, open, openat};
use nix::sys::stat::{Mode, mkdirat};
use nix::unistd::{UnlinkatFlags, unlinkat};
use pplx_space_byte_size::DiskSize;
use pplx_space_nofollow_fs::contained_copy::{
    ContainedCopyError, open_contained, require_single_link_regular_file,
};

use crate::{Attachment, DriveBackend, DriveError, SECTOR_BYTES};

mod counter;
mod discard;
mod lock;
mod point;
mod retired;

use counter::write_counter;
pub use counter::{SAVE_COUNTER_FILE_NAME, SAVE_COUNTER_TEMPORARY_NAME};
pub use discard::{ATTACHED_ONCE_FILE_NAME, DISCARDED_DIRECTORY_NAME};
use discard::{hold_the_name, refuse_discarded, remove_discarded};
pub use lock::{DriveLock, KEPT_DIRECTORY_NAME, LOCK_FILE_NAME};
pub use point::{POINT_NAME_MAX_BYTES, POINT_TEMPORARY_NAME, Point, PutBack};
pub use retired::RETIRED_DIRECTORY_NAME;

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
    /// A flush of `file` failed. Nothing sets it back: the pin is dropped.
    flush_failed: bool,
}

impl FileDrive {
    /// Names a drive and touches nothing on the host.
    ///
    /// `directory` is the drive's own directory under `root`: one name, not
    /// a path. Fails with [`DriveError::Unsafe`] when `root` is not absolute
    /// or `directory` is empty, `.`, `..`, [`RETIRED_DIRECTORY_NAME`],
    /// [`KEPT_DIRECTORY_NAME`], longer than 255 bytes, or holds a `/` or a
    /// NUL.
    ///
    /// `read_only` is the caller's word. [`Attachment::read_only`] reports
    /// it, [`DriveBackend::flush`] then does nothing, and
    /// [`FileDrive::create`] refuses.
    pub fn new(root: &Path, directory: &str, read_only: bool) -> Result<Self, DriveError> {
        let reserved = [RETIRED_DIRECTORY_NAME, KEPT_DIRECTORY_NAME].contains(&directory);
        if reserved || !is_one_name(directory) || !root.is_absolute() {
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
    /// It never makes the root, and it opens the root once: the walk to
    /// the drive's directory, the making of it and the last sync are in
    /// the root that it opened. A directory that has the root's path by
    /// then gets nothing, and the last look fails the call: no drive is
    /// at the drive's path. A file that is there keeps its length and
    /// its data, whatever `size` is, with one exception: a file of length
    /// zero holds no data and gets the size. So a `create` that a crash cut
    /// short is finished by the next one. A `create` that fails can leave
    /// the directory, a file of length zero in it, a save counter, or the
    /// whole drive with a sync still to do; the next `create` does what is
    /// left.
    ///
    /// One `create` at a time works in a drive's directory. Another waits
    /// for it, in this process and in every other on the host, and then
    /// finds the file that the first one made.
    ///
    /// Before a file gets its size, a save counter of zero is made where
    /// there is none, so a file with a size has a counter. A counter that
    /// is there is kept, and its name is made durable before the size: a
    /// `create` that failed can have left it not yet so. A file with a size
    /// that has lost its counter gets none.
    ///
    /// It does not tell whether it made the file. A caller that must put a
    /// file system on a new drive looks at the drive's content: a crash
    /// between `create` and that step leaves a file that is there and empty.
    ///
    /// `lock` is the drive's lock, held by the caller: see
    /// [`FileDrive::lock`]. With it, one `create`, raise of the counter or
    /// `retire` runs on the drive at a time, and a `create` after a
    /// `retire` finds the record and makes nothing.
    ///
    /// Fails with [`DriveError::Io`] before it touches the host when the
    /// drive was named read-only: such a handle makes no drive, and finishes
    /// none. Fails with [`DriveError::InvalidSize`] before it touches the
    /// host unless `size` is a multiple of [`SECTOR_BYTES`], with
    /// [`DriveError::Io`] when `lock` is not this drive's, with
    /// [`DriveError::Missing`] when the root is absent or the drive is
    /// retired, and with [`DriveError::Unsafe`] for what `prepare` refuses
    /// with it. Fails with [`DriveError::Io`] of the kind `ResourceBusy`,
    /// and makes nothing, when a `discard` moved the drive away and did
    /// not remove it, or when a `create` before this one found its
    /// directory moved: a `discard` or a `retire` finishes that first.
    ///
    /// After its last step in the drive's directory it looks at the
    /// drive's path once more. Fails with [`DriveError::Missing`] when no
    /// directory is there then, and with [`DriveError::Replaced`] when the
    /// directory there is not the one it worked in: the host moved that
    /// one, and what `create` made is not at the drive's path. A move
    /// after that look is not seen.
    ///
    /// Before it answers that the directory is not at the drive's path,
    /// with one of the two or with [`DriveError::Unsafe`], it makes an
    /// empty directory at [`DISCARDED_DIRECTORY_NAME`] in the drive's kept
    /// directory, durably. The file is then somewhere on the host, where
    /// nothing here finds it, and a second `create` would make a second
    /// file for the one drive. So the next `create` is refused, as after
    /// a `discard` that was cut short, until a `discard` or a `retire`
    /// ran: the caller decides what the drive is now. When that directory
    /// cannot be made, the answer is the failure of that step, a
    /// [`DriveError::Io`].
    pub fn create(&self, lock: &mut DriveLock, size: DiskSize) -> Result<(), DriveError> {
        self.refuse_read_only()?;
        if !size.as_bytes().is_multiple_of(SECTOR_BYTES) {
            return Err(DriveError::InvalidSize(size.as_bytes()));
        }
        self.require_lock(lock)?;
        self.refuse_retired()?;
        refuse_discarded(lock)?;
        #[cfg(test)]
        {
            if let Some(step) = BEFORE_CREATE_OPENS_ROOT.take() {
                step();
            }
        }
        self.create_in(&self.open_root()?, lock, size)
    }

    /// What `create` does after its checks, in `root`: the root, open.
    /// It looks the root up by its path nowhere. `lock` is the drive's
    /// lock, for the kept directory that it holds open.
    fn create_in(&self, root: &File, lock: &DriveLock, size: DiskSize) -> Result<(), DriveError> {
        let directory = open_or_make_directory_in(root, self.directory_name()?)?;
        let file = open_or_make_file(&directory)?;
        let metadata = self.checked_metadata(&file)?;
        if metadata.len() == 0 {
            match self.read_counter(&directory) {
                // A `create` that failed in the write of the counter can
                // have left the counter's name not yet durable. With the
                // size set first, a crash could keep the size and lose the
                // name: a drive that lost its counter.
                Ok(_) => sync_directory(&directory).map_err(DriveError::Io)?,
                Err(DriveError::Missing) => write_counter(&directory, 0)?,
                Err(error) => return Err(error),
            }
            file.set_len(size.as_bytes()).map_err(DriveError::Io)?;
        }
        // The file before the directories: a name that is durable leads
        // to a file that has its size.
        sync_file(&file).map_err(DriveError::Io)?;
        sync_directory(&directory).map_err(DriveError::Io)?;
        #[cfg(test)]
        {
            if let Some(step) = BEFORE_CREATE_LOOKS_AGAIN.take() {
                step();
            }
        }
        // The host can have moved the directory since it was opened. An
        // `Ok` would then say that the drive is at its path.
        let answer = match self.is_at(&directory, &self.directory) {
            Ok(true) => None,
            Ok(false) => Some(DriveError::Replaced),
            Err(error) => Some(error),
        };
        if let Some(answer) = answer {
            // These three say that the directory is not at its path. Any
            // other error is of the look itself, which then says nothing
            // of where the directory is.
            if matches!(
                answer,
                DriveError::Missing | DriveError::Replaced | DriveError::Unsafe
            ) {
                // Before the answer: the caller can call again at once.
                hold_the_name(lock)?;
            }
            return Err(answer);
        }
        // Each time, not only when this call made the directory: a call
        // that made it and stopped before this sync has no later call that
        // knows of it.
        sync_directory(root).map_err(DriveError::Io)
    }

    /// Opens the root, and no symbolic link at its name.
    fn open_root(&self) -> Result<File, DriveError> {
        // As the shared walk opens it: after a `/` or a `.` at the end
        // the OS would follow a link at the root's name.
        let root: PathBuf = self.root.components().collect();
        let flags = OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC;
        open(root.as_path(), flags, Mode::empty())
            .map(File::from)
            .map_err(|errno| open_error(errno.into()))
    }

    /// Retires the drive: writes the record that the drive's name is used
    /// up on this host, then removes the drive's save counter, its file,
    /// the `others` and its directory, in that order, and returns once that
    /// is durable.
    ///
    /// The record stays, see [`FileDrive::is_retired`], and so does the
    /// drive's kept directory, see [`FileDrive::lock`]. From then on
    /// `create`, `prepare` and the calls of the save counter fail with
    /// [`DriveError::Missing`] for this drive, and a `retire` passes: a
    /// `retire` that failed, or that a crash cut short, is finished by the
    /// next one. A drive that was never made is retired in the same way:
    /// the record is written and nothing else is made.
    ///
    /// Before the record it removes what a `discard` moved into the kept
    /// directory and did not remove, as the next `discard` does, with the
    /// `others`, and a repeat of it does the same. The empty directory
    /// that a `create` left there, see [`FileDrive::create`], goes in the
    /// same way. It syncs the root before that removal, so that the move
    /// is durable first. So a `retire` that passes leaves neither the
    /// drive's directory nor what a `discard` moved.
    ///
    /// `lock` is the drive's lock, held by the caller: see
    /// [`FileDrive::lock`].
    ///
    /// `others` are the names that the caller keeps in the drive's
    /// directory. Each is one name, as for [`FileDrive::new`]. They are
    /// there for as long as the file is.
    ///
    /// It takes the drive, so no call on this handle comes after it. A
    /// handle that `prepare` pinned keeps the file open until `retire`
    /// returns, and the host frees the file's space no sooner. It does not
    /// know whether a guest runs on the file: the caller decides when a
    /// drive goes.
    ///
    /// Fails with [`DriveError::Missing`] when the root is absent, with
    /// [`DriveError::Unsafe`] when a symbolic link is on the way to the
    /// directory or to the record, when the directory is not one, when a
    /// directory is at one of the drive's names or of the `others` in it,
    /// or when one of the `others` is not one name, and with
    /// [`DriveError::Io`] when `lock` is not this drive's or the directory
    /// holds a name that is not the drive's and not one of the `others`.
    /// Nothing is written or removed then. A point is such a name: the
    /// caller drops the points of a drive before it retires the drive. The
    /// name [`POINT_TEMPORARY_NAME`] is the drive's, and goes with its
    /// file.
    ///
    /// Fails with [`DriveError::Unsafe`] when what is at
    /// [`DISCARDED_DIRECTORY_NAME`] in the kept directory is not a
    /// directory, and with [`DriveError::Io`] when what a `discard` left
    /// there holds a name that is not the drive's and not one of the
    /// `others`. No record is written then and the drive's directory is as
    /// it was; of what the `discard` left, the drive's names and the
    /// `others` are gone.
    ///
    /// After the record it can stop part of the way: on an I/O error, or
    /// on a directory or another name that was put into the drive's
    /// directory while it runs, which stays. The drive is then retired and
    /// is whole, or has no counter, or is its directory with no file. The
    /// counter is gone, and durably so, before the file is touched.
    pub fn retire(self, lock: &mut DriveLock, others: &[&str]) -> Result<(), DriveError> {
        if !others.iter().copied().all(is_one_name) {
            return Err(DriveError::Unsafe);
        }
        self.require_lock(lock)?;
        let directory = match self.open_directory() {
            // Never made, or a `retire` before this one took it.
            Err(DriveError::Missing) => None,
            directory => Some(directory?),
        };
        if directory.is_some() {
            self.refuse_unknown_names(others)?;
            self.refuse_a_directory_in_it()?;
        }
        // What a `discard` moved and did not remove holds the drive's
        // bytes. Before the record, so that a failure here leaves a drive
        // that is not retired, with its directory as it was. The root
        // first: until it is synced a crash can undo the move, so nothing
        // of what was moved is removed before it.
        self.sync_root()?;
        remove_discarded(lock, others)?;
        #[cfg(test)]
        if let Some(change) = BEFORE_RETIRE_RECORDS.take() {
            change();
        }
        // A drop whose sync failed can have left the removal of a point
        // that is not durable. After the record no drop syncs for it.
        if let Some(directory) = &directory {
            sync_directory(directory).map_err(DriveError::Io)?;
        }
        self.record_retired()?;
        let Some(directory) = directory else {
            return Ok(());
        };
        remove_name(&directory, SAVE_COUNTER_FILE_NAME)?;
        remove_name(&directory, SAVE_COUNTER_TEMPORARY_NAME)?;
        sync_directory(&directory).map_err(DriveError::Io)?;
        remove_name(&directory, DISK_FILE_NAME)?;
        remove_name(&directory, POINT_TEMPORARY_NAME)?;
        for other in others {
            remove_name(&directory, other)?;
        }
        fs::remove_dir(&self.directory).map_err(DriveError::Io)?;
        self.sync_root()
    }

    /// Refuses a drive that the caller named read-only. What the refusal
    /// is, is said here and nowhere else.
    fn refuse_read_only(&self) -> Result<(), DriveError> {
        if self.read_only {
            return Err(DriveError::Io(io::Error::new(
                io::ErrorKind::InvalidInput,
                "a drive named read-only is not made",
            )));
        }
        Ok(())
    }

    fn sync_root(&self) -> Result<(), DriveError> {
        let root = File::open(&self.root).map_err(open_error)?;
        // Not as the error of the open: what a sync answers says nothing
        // of the kind of a name.
        sync_directory(&root).map_err(io_error)
    }

    /// Refuses a directory that holds a name that is not the drive's and
    /// not one of `others`. Such a name stops `retire` at its last step,
    /// with the drive gone and the directory still there, so it is looked
    /// for before the first step.
    fn refuse_unknown_names(&self, others: &[&str]) -> Result<(), DriveError> {
        for entry in fs::read_dir(&self.directory).map_err(DriveError::Io)? {
            let name = entry.map_err(DriveError::Io)?.file_name();
            let own = [
                SAVE_COUNTER_FILE_NAME,
                SAVE_COUNTER_TEMPORARY_NAME,
                DISK_FILE_NAME,
                POINT_TEMPORARY_NAME,
            ];
            if !own.iter().chain(others).any(|known| name == *known) {
                return Err(DriveError::Io(io::ErrorKind::DirectoryNotEmpty.into()));
            }
        }
        Ok(())
    }

    /// Refuses a directory at a name in the drive's directory. `retire`
    /// and `discard` run it after [`FileDrive::refuse_unknown_names`], so
    /// each name is one that they remove. A directory is not removed as a
    /// name is: it would stop the removal part of the way, with the drive
    /// gone.
    fn refuse_a_directory_in_it(&self) -> Result<(), DriveError> {
        for entry in fs::read_dir(&self.directory).map_err(DriveError::Io)? {
            let kind = entry
                .and_then(|entry| entry.file_type())
                .map_err(DriveError::Io)?;
            if kind.is_dir() {
                return Err(DriveError::Unsafe);
            }
        }
        Ok(())
    }

    /// Opens a path under the root with the walk that every backend shares.
    fn open_beneath_root(&self, path: &Path) -> Result<File, DriveError> {
        open_contained(&self.root, path).map_err(walk_error)
    }

    fn open_directory(&self) -> Result<File, DriveError> {
        self.open_directory_at(&self.directory)
    }

    fn open_directory_at(&self, path: &Path) -> Result<File, DriveError> {
        let directory = self.open_beneath_root(path)?;
        if !directory.metadata().map_err(DriveError::Io)?.is_dir() {
            return Err(DriveError::Unsafe);
        }
        Ok(directory)
    }

    /// Whether the directory at `path` now is `held`: the same device and
    /// inode. `held` is open, which keeps its inode number from being used
    /// again.
    fn is_at(&self, held: &File, path: &Path) -> Result<bool, DriveError> {
        let found = self.open_directory_at(path)?;
        let found = found.metadata().map_err(DriveError::Io)?;
        let held = held.metadata().map_err(DriveError::Io)?;
        Ok((found.dev(), found.ino()) == (held.dev(), held.ino()))
    }

    /// Opens the directory at `path`, which is one name under the root,
    /// and makes it (0700) where it is absent.
    fn open_or_make_directory(&self, path: &Path) -> Result<File, DriveError> {
        match self.open_directory_at(path) {
            Err(DriveError::Missing) => {
                make_directory(path)?;
                self.open_directory_at(path)
            }
            other => other,
        }
    }

    /// Opens the file at `path`, one name in `directory`, that is there to
    /// be there and holds nothing: a record, a lock file. Makes it (0600)
    /// where it is absent when `make` is set. `None` when it is absent.
    fn open_empty_file(
        &self,
        directory: &File,
        path: &Path,
        make: bool,
    ) -> Result<Option<File>, DriveError> {
        // Not for writing, and with no wait for the other end of a pipe.
        let mut flags = OFlag::O_RDONLY | OFlag::O_NOFOLLOW | OFlag::O_NONBLOCK | OFlag::O_CLOEXEC;
        if make {
            flags |= OFlag::O_CREAT;
        }
        let name = path.file_name().ok_or(DriveError::Unsafe)?;
        match openat(directory, name, flags, Mode::S_IRUSR | Mode::S_IWUSR) {
            Ok(file) => {
                let file = File::from(file);
                require_single_link_regular_file(&self.root, path, &file).map_err(walk_error)?;
                Ok(Some(file))
            }
            Err(Errno::ENOENT) => Ok(None),
            // The name is a symbolic link, a directory where a file is to
            // be made, or a socket.
            Err(Errno::ELOOP | Errno::EISDIR) => Err(DriveError::Unsafe),
            Err(errno) if is_socket_answer(errno) => Err(DriveError::Unsafe),
            Err(errno) => Err(DriveError::Io(errno.into())),
        }
    }

    /// What is at the drive's path, when it is the pinned file, and
    /// [`DriveError::Replaced`] when it is another.
    fn found_at_path(&self, pin: &Pin) -> Result<Metadata, DriveError> {
        let found = self
            .open_beneath_root(&self.path)?
            .metadata()
            .map_err(DriveError::Io)?;
        // The pin keeps the file's inode number from being used again.
        if (found.dev(), found.ino()) != (pin.device, pin.inode) {
            return Err(DriveError::Replaced);
        }
        Ok(found)
    }

    /// The name of the drive's directory in the root.
    fn directory_name(&self) -> Result<&OsStr, DriveError> {
        self.directory.file_name().ok_or(DriveError::Unsafe)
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
    ///
    /// Besides what the trait says: it looks for the drive's record each
    /// time, also with the file pinned. So a handle that pinned the file
    /// before the drive was retired gets [`DriveError::Missing`] from then
    /// on, as a new handle does, and not the attachment it got before.
    /// With the file pinned it fails as [`FileDrive::is_retired`] does
    /// too, and the pin stays as it is until `release`.
    ///
    /// While a put back is pending it fails with
    /// [`DriveError::PutBackPending`], and for a bad pending mark with
    /// [`DriveError::BadPutBackMark`]. A pin of a file that a put back
    /// then replaced fails with [`DriveError::Replaced`].
    fn prepare(&mut self) -> Result<Attachment, DriveError> {
        // Before the answer from the pin: the record can be younger than
        // the pin.
        self.refuse_retired()?;
        if let Some(pin) = &self.pin {
            self.refuse_pending_pin(pin)?;
            return Ok(pin.attachment.clone());
        }
        let file = self.open_beneath_root(&self.path)?;
        let metadata = self.checked_metadata(&file)?;
        self.refuse_pending_file(&file)?;
        let length = metadata.len();
        let size = DiskSize::b(length).map_err(|_| DriveError::InvalidSize(length))?;
        let growth_bytes = if self.read_only { 0 } else { length };
        let attachment = Attachment::new(self.path.clone(), size, self.read_only, growth_bytes)?;
        self.pin = Some(Pin {
            file,
            device: metadata.dev(),
            inode: metadata.ino(),
            attachment: attachment.clone(),
            flush_failed: false,
        });
        Ok(attachment)
    }

    /// The descriptor is read-only, also on a writable drive: it is for
    /// binding the file where the hypervisor opens it, not for I/O.
    ///
    /// It reads the pin only, and not the drive's record: a handle that
    /// pinned the file before the drive was retired gets the same
    /// descriptor here until `release`. `prepare` and `check` tell that
    /// the drive is retired. It does read the pinned file's pending mark,
    /// and fails as `prepare` does for it. Only for a file that has a mark
    /// does it look at the drive's path: it fails with
    /// [`DriveError::Replaced`] when another file is there, and as `check`
    /// does when the path cannot be opened.
    fn pinned(&self) -> Result<BorrowedFd<'_>, DriveError> {
        let pin = self.pin.as_ref().ok_or(DriveError::NotPrepared)?;
        self.refuse_pending_pin(pin)?;
        Ok(pin.file.as_fd())
    }

    /// Besides what the trait says: fails with [`DriveError::Missing`]
    /// when the drive is retired, also while its file is there, with
    /// [`DriveError::Unsafe`] when a symbolic link is on the way, a socket
    /// is at the file's name or the file has got a second name, and with
    /// [`DriveError::Unavailable`] when its length is no longer the size
    /// `prepare` found. With [`DriveError::PutBackPending`] while a put
    /// back is pending.
    fn check(&self) -> Result<(), DriveError> {
        let pin = self.pin.as_ref().ok_or(DriveError::NotPrepared)?;
        self.refuse_retired()?;
        let found = self.found_at_path(pin)?;
        if found.nlink() > 1 {
            return Err(DriveError::Unsafe);
        }
        if found.len() != pin.attachment.size().as_bytes() {
            return Err(DriveError::Unavailable);
        }
        self.refuse_pending_pin(pin)
    }

    /// Syncs the pinned file, data and metadata, whatever the path leads to
    /// now. After a sync that failed it syncs this pin no more, as the
    /// trait says: Linux can take the pages of a failed write-back as
    /// written, and the next sync of the same descriptor then succeeds
    /// without them.
    fn flush(&mut self) -> Result<(), DriveError> {
        let pin = self.pin.as_mut().ok_or(DriveError::NotPrepared)?;
        if self.read_only {
            return Ok(());
        }
        if pin.flush_failed {
            return Err(DriveError::FlushFailed);
        }
        if let Err(error) = sync_file(&pin.file) {
            // Before the answer: no later call finds the pin without it.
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

/// Whether `name` is one name in a directory, and not a path.
fn is_one_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= NAME_MAX_BYTES
        && name != "."
        && name != ".."
        && !name.contains(['/', '\0'])
}

/// Makes the directory at `path` (0700). One that is there is taken as
/// made: another call can have made it since the caller looked.
fn make_directory(path: &Path) -> Result<(), DriveError> {
    match DirBuilder::new().mode(0o700).create(path) {
        Err(error) if error.kind() != io::ErrorKind::AlreadyExists => Err(io_error(error)),
        _ => Ok(()),
    }
}

/// Opens the directory at `name` in `parent`, and makes it (0700) where it
/// is absent. Another call can have made it since the look: one that is
/// there is taken as made.
fn open_or_make_directory_in(parent: &File, name: &OsStr) -> Result<File, DriveError> {
    match open_directory_in(parent, name) {
        Err(DriveError::Missing) => {
            match mkdirat(parent, name, Mode::S_IRWXU) {
                Ok(()) | Err(Errno::EEXIST) => {}
                Err(errno) => return Err(io_error(errno.into())),
            }
            open_directory_in(parent, name)
        }
        other => other,
    }
}

/// Opens the directory at `name` in `parent`, from the descriptor of
/// `parent`: what is at the path of `parent` now has no part in it.
fn open_directory_in(parent: &File, name: &OsStr) -> Result<File, DriveError> {
    let flags = OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC;
    match openat(parent, name, flags, Mode::empty()) {
        Ok(directory) => Ok(File::from(directory)),
        Err(Errno::ENOENT) => Err(DriveError::Missing),
        // The name is not a directory. A symbolic link answers so too, or
        // with the first of the two.
        Err(Errno::ELOOP | Errno::ENOTDIR) => Err(DriveError::Unsafe),
        Err(errno) => Err(DriveError::Io(errno.into())),
    }
}

/// Whether `errno` is what an open answers for the name of a socket: ENXIO
/// on Linux, EOPNOTSUPP on macOS. Both count on every OS, so that the tests
/// of the second number run wherever the tests run. Only the error of an
/// open is asked: see [`open_error`].
fn is_socket_answer(errno: Errno) -> bool {
    matches!(errno, Errno::ENXIO | Errno::EOPNOTSUPP)
}

/// Opens the drive's file in `directory`, the drive's directory, and makes
/// it (0600) where it is absent.
///
/// From the directory's descriptor, so that a link put at the directory's
/// name after the walk cannot move the file. A program that the process
/// starts does not get the descriptor.
fn open_or_make_file(directory: &File) -> Result<File, DriveError> {
    let flags =
        OFlag::O_RDWR | OFlag::O_CREAT | OFlag::O_NOFOLLOW | OFlag::O_NONBLOCK | OFlag::O_CLOEXEC;
    openat(
        directory,
        DISK_FILE_NAME,
        flags,
        Mode::S_IRUSR | Mode::S_IWUSR,
    )
    .map(File::from)
    .map_err(|errno| match errno {
        // The name is a symbolic link, a directory, or a socket.
        Errno::ELOOP | Errno::EISDIR => DriveError::Unsafe,
        errno if is_socket_answer(errno) => DriveError::Unsafe,
        errno => DriveError::Io(errno.into()),
    })
}

/// Takes `name` out of `directory`. A symbolic link at the name goes, not
/// what it leads to, and a directory at the name stays.
fn remove_name(directory: &File, name: &str) -> Result<(), DriveError> {
    match unlinkat(directory, name, UnlinkatFlags::NoRemoveDir) {
        Ok(()) | Err(Errno::ENOENT) => Ok(()),
        Err(errno) => Err(DriveError::Io(errno.into())),
    }
}

#[cfg(test)]
thread_local! {
    /// Set by a test: what the next `retire` on this thread runs, once,
    /// after its checks and before it writes the record. A test puts a
    /// directory into the drive's directory there, at the point where no
    /// check can see it.
    static BEFORE_RETIRE_RECORDS: std::cell::Cell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::Cell::new(None) };
}

#[cfg(test)]
thread_local! {
    /// Set by a test: what the next `create` on this thread runs, once,
    /// after its checks and before it opens the root. A test changes
    /// there what is at the root's path, at the point where only the
    /// open of the root can refuse it.
    static BEFORE_CREATE_OPENS_ROOT: std::cell::Cell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::Cell::new(None) };
}

#[cfg(test)]
thread_local! {
    /// Set by a test: what the next `create` on this thread runs, once,
    /// after its last step in the drive's directory and before it looks
    /// at the drive's path again. A test moves the directory there, at
    /// the point where only that look can tell.
    static BEFORE_CREATE_LOOKS_AGAIN: std::cell::Cell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::Cell::new(None) };
}

fn walk_error(error: ContainedCopyError) -> DriveError {
    match error {
        ContainedCopyError::Escape { .. } => DriveError::Unsafe,
        // The walk names the call that failed. Its opens are opens of a
        // name; its look at a file that is open is not.
        ContainedCopyError::Io {
            op: WALK_OPEN,
            source,
            ..
        } => open_error(source),
        ContainedCopyError::Io { source, .. } => io_error(source),
    }
}

/// How the shared walk names a failed open in its error.
const WALK_OPEN: &str = "open";

/// The error of the open of a name. Here, and nowhere else, EOPNOTSUPP is
/// [`DriveError::Unsafe`]: macOS answers it for the name of a socket.
fn open_error(error: io::Error) -> DriveError {
    if error.raw_os_error() == Some(Errno::EOPNOTSUPP as i32) {
        return DriveError::Unsafe;
    }
    io_error(error)
}

/// The error of a call that opens no name: a sync, a mkdir, a look at a
/// path. EOPNOTSUPP stays an I/O error with its source here. On Linux it
/// is the number of ENOTSUP, which a file system answers for a call that
/// it does not have, and [`DriveError::Unsafe`] is a word on what is at a
/// name, not on what the file system can do.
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
    /// What [`sync_file`] and [`sync_directory`] synced on this thread,
    /// each as its device and its inode, in order. A test takes the list.
    static SYNCED: std::cell::RefCell<Vec<(u64, u64)>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// Puts `synced` on the list of the test build.
#[cfg(test)]
fn record_synced(synced: &File) -> io::Result<()> {
    let metadata = synced.metadata()?;
    SYNCED.with_borrow_mut(|list| list.push((metadata.dev(), metadata.ino())));
    Ok(())
}

#[cfg(test)]
thread_local! {
    /// Set by a test: the next [`sync_file`] on this thread fails, once,
    /// and syncs nothing.
    static FAIL_NEXT_FILE_SYNC: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Set by a test: the next [`sync_file`] of the file with this inode on
    /// this thread fails, once.
    static FAIL_SYNC_OF: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
}

/// Syncs a drive's file, data and metadata. Every sync of a drive's file
/// goes through here. Outside a test build it is the sync and nothing
/// else. A test can tell that a call synced the file, and where among its
/// syncs of directories, and can make one call fail, which no file on a
/// healthy disk does.
fn sync_file(file: &File) -> io::Result<()> {
    #[cfg(test)]
    if FAIL_NEXT_FILE_SYNC.take() {
        return Err(io::Error::other("a test failed this sync"));
    }
    #[cfg(test)]
    if FAIL_SYNC_OF.get() == Some(file.metadata()?.ino()) {
        FAIL_SYNC_OF.set(None);
        return Err(io::Error::other("a test failed this sync"));
    }
    file.sync_all()?;
    #[cfg(test)]
    record_synced(file)?;
    Ok(())
}

/// Syncs a directory. Every sync of a directory that the file drive makes
/// itself goes through here, so that a test can tell which directories a
/// call synced, and can make one sync fail, which no directory on a
/// healthy disk does. The counter is written by `write_at_with`, which
/// syncs the directory for itself.
fn sync_directory(directory: &File) -> io::Result<()> {
    #[cfg(test)]
    if FAIL_NEXT_DIRECTORY_SYNC.take() {
        return Err(io::Error::other("a test failed this sync"));
    }
    directory.sync_all()?;
    #[cfg(test)]
    record_synced(directory)?;
    Ok(())
}

#[cfg(test)]
thread_local! {
    /// Set by a test: the next [`sync_directory`] on this thread fails,
    /// once, and syncs nothing.
    static FAIL_NEXT_DIRECTORY_SYNC: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(test)]
mod tests;
