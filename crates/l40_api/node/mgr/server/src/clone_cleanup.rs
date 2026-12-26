//! Disposal of unpublished clones uses the same resource identity as creation.
//! Destruction requires both the original inode and a still-private root.
//! Sharing a root revokes that authority: a cache peer could graft another
//! sandbox's real directories beneath it without changing the root inode.
//! The cache and run roots open as `CloneTree::open` opens them; a refused
//! root is an `Io` error.
//!
//! No removal here enters, unlinks or deletes anything that is mounted: the
//! mount number of each name is checked first. Nothing is unmounted. What was
//! removed before the mount was met stays removed.
//! A subvolume is deleted whole, after the check of its own number and a look
//! in the mount table for mounts at or below it. A snapshot is looked up the
//! same way before anything in it is removed, and the number of each directory
//! entered in it is checked too. The look sees only the mount namespace of the
//! node manager, and not a mount whose source lies in the subvolume. A mount
//! made between the look and the delete of a subvolume is not seen.
//! A check that cannot be made, because a number cannot be read or a
//! directory or name to compare cannot be opened, is logged once for the
//! removal, which goes on as it would without that check. Only two numbers
//! that were read and differ refuse.
use std::cell::Cell;
use std::ffi::OsStr;
use std::fs::File;
use std::io;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use nix::fcntl::{OFlag, openat};
use nix::sys::stat::Mode;
use nix::unistd::{UnlinkatFlags, unlinkat};
#[cfg(target_os = "linux")]
use pplx_space_nofollow_fs::same_mount::mount_number;

use crate::proto::CloneDirectoryIdentity;
use crate::service::trusted_paths;

const DIRECTORY: OFlag = OFlag::O_RDONLY
    .union(OFlag::O_DIRECTORY)
    .union(OFlag::O_NOFOLLOW)
    .union(OFlag::O_CLOEXEC);

#[derive(Debug, thiserror::Error)]
pub(crate) enum CloneDisposalError {
    #[error("prepared clone root identity is missing or changed")]
    RootIdentity,
    #[error("prepared clone root is no longer private; operator repair required")]
    SharedRoot,
    #[error("prepared clone has unexpected runtime files")]
    UnexpectedRuntime,
    #[cfg(target_os = "linux")]
    #[error("refusing to delete the filesystem root")]
    FilesystemRoot,
    #[error("{} is a mount point", path.display())]
    Mounted { path: PathBuf },
    #[error("prepared clone disposal traversal budget exhausted")]
    BudgetExhausted,
    #[error("prepared clone disposal filesystem operation failed: {0}")]
    Io(#[from] io::Error),
}

impl CloneDisposalError {
    /// Puts the directory `parent` in front of the path of a mount below it.
    fn under(self, parent: &OsStr) -> Self {
        match self {
            Self::Mounted { path } => Self::Mounted {
                path: Path::new(parent).join(path),
            },
            error => error,
        }
    }
}

/// There are no mount numbers to compare on other systems.
#[cfg(not(target_os = "linux"))]
fn mount_number(_file: &File) -> io::Result<u64> {
    Ok(0)
}

/// Lets a test stand in for the mount table on its own thread.
#[cfg(all(test, target_os = "linux"))]
pub(crate) mod listed_mounts {
    thread_local! {
        pub(crate) static TABLE: std::cell::RefCell<Option<Result<Vec<u8>, ()>>> = const {
            std::cell::RefCell::new(None)
        };
    }
}

/// The mount checks of one removal.
#[derive(Default)]
pub(crate) struct Mounts {
    /// Whether a check that could not be made was logged.
    unchecked: Cell<bool>,
}

impl Mounts {
    fn unchecked(&self, error: &io::Error) {
        if !self.unchecked.replace(true) {
            tracing::warn!(%error, "a mount check could not be made; the removal goes on");
        }
    }

    /// The mount number of `file`, if it can be read.
    pub(crate) fn number(&self, file: &File) -> Option<u64> {
        #[cfg(all(test, target_os = "linux"))]
        let read = tests::mount_stand_in(file).unwrap_or_else(|| mount_number(file));
        #[cfg(not(all(test, target_os = "linux")))]
        let read = mount_number(file);
        read.map_err(|error| self.unchecked(&error)).ok()
    }

    /// Refuses `file`, which is `name`, if its number was read and is not
    /// `mount`, the number read for what holds it.
    pub(crate) fn require(
        &self,
        file: &File,
        mount: Option<u64>,
        name: &OsStr,
    ) -> Result<(), CloneDisposalError> {
        let Some(mount) = mount else {
            return Ok(());
        };
        if self.number(file).is_some_and(|number| number != mount) {
            return Err(CloneDisposalError::Mounted { path: name.into() });
        }
        Ok(())
    }
}

/// [`Mounts::require`] for a name of any type, without opening what it names.
/// False if there is no such name.
#[cfg(target_os = "linux")]
fn check_name(
    directory: &File,
    name: &OsStr,
    mount: Option<u64>,
    mounts: &Mounts,
) -> Result<bool, CloneDisposalError> {
    let pinned = OFlag::O_PATH | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC;
    match openat(directory, name, pinned, Mode::empty()) {
        Ok(fd) => mounts.require(&File::from(fd), mount, name).map(|()| true),
        Err(nix::errno::Errno::ENOENT) => Ok(false),
        Err(error) => {
            mounts.unchecked(&error.into());
            Ok(true)
        }
    }
}

#[cfg(not(target_os = "linux"))]
fn check_name(
    _directory: &File,
    _name: &OsStr,
    _mount: Option<u64>,
    _mounts: &Mounts,
) -> Result<bool, CloneDisposalError> {
    Ok(true)
}

/// The kernel refuses to remove a mount point of this mount namespace, which
/// covers one that was made after the check.
fn unlink(directory: &File, name: &OsStr, flags: UnlinkatFlags) -> Result<(), CloneDisposalError> {
    unlinkat(directory, name, flags).map_err(|errno| match errno {
        nix::errno::Errno::EBUSY => CloneDisposalError::Mounted { path: name.into() },
        errno => errno.into(),
    })
}

impl From<nix::errno::Errno> for CloneDisposalError {
    fn from(error: nix::errno::Errno) -> Self {
        Self::Io(error.into())
    }
}

pub(crate) fn dispose(
    cache: &Path,
    run: &Path,
    id: &str,
    expected: Option<&CloneDirectoryIdentity>,
) -> Result<(), CloneDisposalError> {
    dispose_with_hook(cache, run, id, expected, || {})
}

pub(crate) fn dispose_with_hook(
    cache: &Path,
    run: &Path,
    id: &str,
    expected: Option<&CloneDirectoryIdentity>,
    after_pin: impl FnOnce(),
) -> Result<(), CloneDisposalError> {
    require_empty_run_directory(run, id)?;
    let cache = trusted_paths::open_directory(cache).map_err(trusted_paths::io_error)?;
    let root = match openat(&cache, id, DIRECTORY, Mode::empty()) {
        Ok(fd) => File::from(fd),
        Err(nix::errno::Errno::ENOENT) => {
            // A retry after filesystem cleanup but before SQLite completion.
            return remove_run_directory(run, id);
        }
        Err(nix::errno::Errno::ELOOP | nix::errno::Errno::ENOTDIR) => {
            return Err(CloneDisposalError::RootIdentity);
        }
        Err(error) => return Err(error.into()),
    };
    let actual = root.metadata()?;
    if !expected
        .is_some_and(|expected| (expected.device, expected.inode) == (actual.dev(), actual.ino()))
    {
        return Err(CloneDisposalError::RootIdentity);
    }
    // Preparation creates mode 0700 owned by sandbox-manager; cloning never
    // changes its owner. Cache peers cannot chmod that inode. The node lifecycle
    // gate excludes cloning's permission release while disposal runs. Do not
    // chmod an exposed root back to private: foreign children may already exist.
    // Even read/traverse access exposes writable descendants after cloning.
    if actual.mode() & 0o777 != 0o700 {
        return Err(CloneDisposalError::SharedRoot);
    }
    after_pin();
    let mut budget = Budget {
        remaining: 100_000,
        deadline: Instant::now() + Duration::from_secs(60),
        mounts: Mounts::default(),
    };
    let name = OsStr::new(id);
    let mount = budget.mounts.number(&cache);
    budget.mounts.require(&root, mount, name)?;
    remove_contents(&root, &mut budget, 0).map_err(|error| error.under(name))?;
    // Every content mutation used the pinned root. The final directory unlink
    // cannot traverse a replacement, and must not report success for one.
    let current = File::from(openat(&cache, id, DIRECTORY, Mode::empty())?).metadata()?;
    if (current.dev(), current.ino()) != (actual.dev(), actual.ino()) {
        return Err(CloneDisposalError::RootIdentity);
    }
    unlink(&cache, name, UnlinkatFlags::RemoveDir)?;
    remove_run_directory(run, id)
}

fn require_empty_run_directory(run: &Path, id: &str) -> Result<(), CloneDisposalError> {
    let run = trusted_paths::open_directory(run).map_err(trusted_paths::io_error)?;
    let mut entries = match nix::dir::Dir::openat(&run, id, DIRECTORY, Mode::empty()) {
        Ok(entries) => entries,
        Err(nix::errno::Errno::ENOENT) => return Ok(()),
        Err(nix::errno::Errno::ELOOP | nix::errno::Errno::ENOTDIR) => {
            return Err(CloneDisposalError::UnexpectedRuntime);
        }
        Err(error) => return Err(error.into()),
    };
    for entry in entries.iter() {
        if !matches!(entry?.file_name().to_bytes(), b"." | b"..") {
            return Err(CloneDisposalError::UnexpectedRuntime);
        }
    }
    Ok(())
}

fn remove_run_directory(run: &Path, id: &str) -> Result<(), CloneDisposalError> {
    let run = trusted_paths::open_directory(run).map_err(trusted_paths::io_error)?;
    // Cloning creates only an empty run directory, never a runtime. Do not
    // recursively remove an unexpected execution or follow a replacement.
    match unlinkat(&run, id, UnlinkatFlags::RemoveDir) {
        Ok(()) | Err(nix::errno::Errno::ENOENT) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

struct Budget {
    remaining: usize,
    deadline: Instant,
    mounts: Mounts,
}

/// Bounded descriptor-relative disposal shared by published cache cleanup.
/// Unlinking a symlink is safe; no symlink is traversed, including parents.
pub(crate) fn remove_at(parent: &File, name: &OsStr) -> Result<bool, CloneDisposalError> {
    remove_identified_at(parent, name, None)
}

/// Delete the subvolume `directory` pins, by ID and without recursion: one
/// holding a nested subvolume fails with ENOTEMPTY rather than taking it too.
/// Returns false when `directory` isn't a subvolume root.
pub(crate) fn destroy_pinned_subvolume(directory: &File) -> Result<bool, CloneDisposalError> {
    let mounts = Mounts::default();
    require_no_mount_on(directory, &mounts)?;
    delete_unmounted_subvolume(directory, &mounts)
}

/// Refuses the directory a caller pinned if it is the top of a mount: its
/// `..` is then on another mount.
#[cfg(target_os = "linux")]
fn require_no_mount_on(directory: &File, mounts: &Mounts) -> Result<(), CloneDisposalError> {
    use std::os::fd::AsRawFd;
    let pinned = OFlag::O_PATH | OFlag::O_CLOEXEC;
    let above = match openat(directory, "..", pinned, Mode::empty()) {
        Ok(fd) => File::from(fd),
        Err(error) => {
            mounts.unchecked(&error.into());
            return Ok(());
        }
    };
    let (Some(inside), Some(outside)) = (mounts.number(directory), mounts.number(&above)) else {
        return Ok(());
    };
    if inside != outside {
        // Only for the message.
        let path = std::fs::read_link(format!("/proc/self/fd/{}", directory.as_raw_fd()))
            .unwrap_or_else(|_| PathBuf::from("the pinned directory"));
        return Err(CloneDisposalError::Mounted { path });
    }
    Ok(())
}

#[cfg(not(target_os = "linux"))]
fn require_no_mount_on(_directory: &File, _mounts: &Mounts) -> Result<(), CloneDisposalError> {
    Ok(())
}

/// Wait until btrfs has committed every change made so far on `directory`'s
/// filesystem, so a deletion survives a host crash. This commits the
/// transaction only, like `btrfs subvolume delete --commit-after`.
#[cfg(target_os = "linux")]
pub(crate) fn commit_transaction(directory: &File) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    let mut transid: u64 = 0;
    // SAFETY: BTRFS_IOC_START_SYNC writes one u64 transaction ID and
    // BTRFS_IOC_WAIT_SYNC reads one; both pointers outlive the calls.
    if unsafe { libc::ioctl(directory.as_raw_fd(), 0x8008_9418u32 as _, &mut transid) } == -1 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: as above.
    if unsafe { libc::ioctl(directory.as_raw_fd(), 0x4008_9416u32 as _, &transid) } == -1 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(not(target_os = "linux"))]
pub(crate) fn commit_transaction(_directory: &File) -> io::Result<()> {
    Ok(())
}

/// [`remove_at`] for a directory a caller already checked: with `expected`,
/// only the directory with that `(st_dev, st_ino)` is removed.
pub(crate) fn remove_identified_at(
    parent: &File,
    name: &OsStr,
    expected: Option<(u64, u64)>,
) -> Result<bool, CloneDisposalError> {
    let mut budget = Budget {
        remaining: 100_000,
        deadline: Instant::now() + Duration::from_secs(60),
        mounts: Mounts::default(),
    };
    let mount = budget.mounts.number(parent);
    let directory = match openat(parent, name, DIRECTORY, Mode::empty()) {
        Ok(fd) => File::from(fd),
        Err(nix::errno::Errno::ENOENT) => return Ok(false),
        Err(nix::errno::Errno::ENOTDIR | nix::errno::Errno::ELOOP) if expected.is_none() => {
            check_name(parent, name, mount, &budget.mounts)?;
            unlink(parent, name, UnlinkatFlags::NoRemoveDir)?;
            return Ok(true);
        }
        Err(error) => return Err(error.into()),
    };
    if let Some(expected) = expected {
        let actual = directory.metadata()?;
        if (actual.dev(), actual.ino()) != expected {
            return Err(CloneDisposalError::RootIdentity);
        }
    }
    budget.mounts.require(&directory, mount, name)?;
    if !delete_subvolume_tree(&directory, &mut budget, 0).map_err(|error| error.under(name))? {
        let original = directory.metadata()?;
        remove_contents(&directory, &mut budget, 0).map_err(|error| error.under(name))?;
        let current = File::from(openat(parent, name, DIRECTORY, Mode::empty())?).metadata()?;
        if (current.dev(), current.ino()) != (original.dev(), original.ino()) {
            return Err(CloneDisposalError::RootIdentity);
        }
        unlink(parent, name, UnlinkatFlags::RemoveDir)?;
    }
    Ok(true)
}

fn remove_contents(
    root: &File,
    budget: &mut Budget,
    depth: usize,
) -> Result<(), CloneDisposalError> {
    walk_contents(root, budget, depth, false)
}

/// A mount point as the mount table writes it, with its octal escapes undone.
#[cfg(target_os = "linux")]
fn mount_point(written: &[u8]) -> PathBuf {
    use std::os::unix::ffi::OsStringExt;
    let mut bytes = Vec::with_capacity(written.len());
    let mut rest = written;
    while let Some((&byte, tail)) = rest.split_first() {
        let escaped = tail
            .get(..3)
            .filter(|_| byte == b'\\')
            .and_then(|digits| std::str::from_utf8(digits).ok())
            .and_then(|digits| u8::from_str_radix(digits, 8).ok());
        bytes.push(escaped.unwrap_or(byte));
        rest = escaped.and_then(|_| tail.get(3..)).unwrap_or(tail);
    }
    std::ffi::OsString::from_vec(bytes).into()
}

#[cfg(target_os = "linux")]
fn mount_table() -> io::Result<Vec<u8>> {
    #[cfg(test)]
    if let Some(table) = listed_mounts::TABLE.with_borrow(Clone::clone) {
        return table.map_err(|()| io::Error::other("no mount table"));
    }
    std::fs::read("/proc/self/mountinfo")
}

/// Refuses `directory` if the mount table lists a mount at or below it.
#[cfg(target_os = "linux")]
fn require_no_mount_in(directory: &File, mounts: &Mounts) -> Result<(), CloneDisposalError> {
    use std::os::fd::AsRawFd;
    let path = std::fs::read_link(format!("/proc/self/fd/{}", directory.as_raw_fd()));
    let (path, table) = match path.and_then(|path| Ok((path, mount_table()?))) {
        Ok(read) => read,
        Err(error) => {
            mounts.unchecked(&error);
            return Ok(());
        }
    };
    // The mount point is the fifth field. Names are bytes, not always UTF-8.
    let below = table
        .split(|&byte| byte == b'\n')
        .filter_map(|line| line.split(|&byte| byte == b' ').nth(4))
        .map(mount_point)
        .find(|point| point.starts_with(&path));
    match below {
        Some(path) => Err(CloneDisposalError::Mounted { path }),
        None => Ok(()),
    }
}

#[cfg(not(target_os = "linux"))]
fn require_no_mount_in(_directory: &File, _mounts: &Mounts) -> Result<(), CloneDisposalError> {
    Ok(())
}

/// [`require_no_mount_in`] for a caller that removes a tree by itself.
pub(crate) fn require_no_mount_in_tree(directory: &File) -> Result<(), CloneDisposalError> {
    require_no_mount_in(directory, &Mounts::default())
}

/// [`delete_subvolume`], refused while a mount is listed at or below it.
fn delete_unmounted_subvolume(
    directory: &File,
    mounts: &Mounts,
) -> Result<bool, CloneDisposalError> {
    if may_be_subvolume(directory)? {
        require_no_mount_in(directory, mounts)?;
    }
    delete_subvolume(directory)
}

#[cfg(target_os = "linux")]
fn may_be_subvolume(directory: &File) -> io::Result<bool> {
    #[cfg(test)]
    if tests::stands_in() {
        return Ok(true);
    }
    // Only btrfs subvolume roots have inode 256.
    Ok(directory.metadata()?.ino() == 256)
}

#[cfg(not(target_os = "linux"))]
fn may_be_subvolume(_directory: &File) -> io::Result<bool> {
    Ok(false)
}

fn delete_subvolume_tree(
    directory: &File,
    budget: &mut Budget,
    depth: usize,
) -> Result<bool, CloneDisposalError> {
    match delete_unmounted_subvolume(directory, &budget.mounts) {
        Err(CloneDisposalError::Io(error)) if error.raw_os_error() == Some(libc::ENOTEMPTY) => {
            // A subvolume can contain other subvolumes, even when the outer
            // root is read-only. Remove child subvolumes by ID without writing
            // ordinary files in that read-only tree, then retry the root.
            walk_contents(directory, budget, depth, true)?;
            delete_unmounted_subvolume(directory, &budget.mounts)
        }
        result => result,
    }
}

fn walk_contents(
    root: &File,
    budget: &mut Budget,
    depth: usize,
    subvolumes_only: bool,
) -> Result<(), CloneDisposalError> {
    if depth > 64 || Instant::now() >= budget.deadline {
        return Err(CloneDisposalError::BudgetExhausted);
    }
    let mount = budget.mounts.number(root);
    // Open an independent directory stream: dup shares the directory offset.
    let mut entries = nix::dir::Dir::openat(root, ".", DIRECTORY, Mode::empty())?;
    for entry in entries.iter() {
        let entry = entry?;
        let name = entry.file_name();
        if name.to_bytes() == b"." || name.to_bytes() == b".." {
            continue;
        }
        budget.remaining = budget
            .remaining
            .checked_sub(1)
            .ok_or(CloneDisposalError::BudgetExhausted)?;
        if Instant::now() >= budget.deadline {
            return Err(CloneDisposalError::BudgetExhausted);
        }
        let file_name = OsStr::from_bytes(name.to_bytes());
        match openat(root, name, DIRECTORY, Mode::empty()) {
            Ok(fd) => {
                let child = File::from(fd);
                budget.mounts.require(&child, mount, file_name)?;
                if !delete_subvolume_tree(&child, budget, depth + 1)
                    .map_err(|error| error.under(file_name))?
                {
                    walk_contents(&child, budget, depth + 1, subvolumes_only)
                        .map_err(|error| error.under(file_name))?;
                    if !subvolumes_only {
                        unlink(root, file_name, UnlinkatFlags::RemoveDir)?;
                    }
                }
            }
            Err(nix::errno::Errno::ENOTDIR | nix::errno::Errno::ELOOP) => {
                // unlinkat does not follow a symlink or mutate a hardlink's target.
                if !subvolumes_only && check_name(root, file_name, mount, &budget.mounts)? {
                    unlink(root, file_name, UnlinkatFlags::NoRemoveDir)?;
                }
            }
            Err(nix::errno::Errno::ENOENT) => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}

#[cfg(not(target_os = "linux"))]
fn delete_subvolume(_directory: &File) -> Result<bool, CloneDisposalError> {
    Ok(false)
}

#[cfg(target_os = "linux")]
fn delete_subvolume(directory: &File) -> Result<bool, CloneDisposalError> {
    use std::os::fd::AsRawFd;
    #[cfg(test)]
    if let Some(deleted) = tests::stand_in(directory) {
        return Ok(deleted?);
    }
    // Only btrfs subvolume roots have inode 256. Ordinary directories continue
    // through descriptor-relative unlink; no btrfs error falls back to rm -rf.
    if directory.metadata()?.ino() != 256 {
        return Ok(false);
    }
    #[repr(C)]
    struct Lookup {
        tree: u64,
        object: u64,
        name: [u8; 4080],
    }
    let mut lookup = Lookup {
        tree: 0,
        object: 256,
        name: [0; 4080],
    };
    // SAFETY: Linux btrfs UAPI INO_LOOKUP has this 4096-byte layout; the fd and
    // writable output buffer remain live for the entire synchronous ioctl.
    let result = unsafe { libc::ioctl(directory.as_raw_fd(), 0xd000_9412u32 as _, &mut lookup) };
    if result == -1 {
        let error = io::Error::last_os_error();
        if error.raw_os_error() == Some(libc::ENOTTY) {
            return Ok(false);
        }
        return Err(error.into());
    }
    if lookup.tree <= 5 {
        return Err(CloneDisposalError::FilesystemRoot);
    }
    #[repr(C)]
    struct Destroy {
        fd: i64,
        transid: u64,
        flags: u64,
        unused: [u64; 4],
        subvolid: u64,
        padding: [u8; 4032],
    }
    let args = Destroy {
        fd: 0,
        transid: 0,
        flags: 1 << 4,
        unused: [0; 4],
        subvolid: lookup.tree,
        padding: [0; 4032],
    };
    // SNAP_DESTROY_V2 with SUBVOL_SPEC_BY_ID addresses the pinned subvolume,
    // including read-only snapshots, without re-resolving its mutable name.
    // SAFETY: the 4096-byte structure matches Linux UAPI and has no pointers.
    if unsafe { libc::ioctl(directory.as_raw_fd(), 0x5000_943f as _, &args) } == -1 {
        return Err(io::Error::last_os_error().into());
    }
    Ok(true)
}

#[cfg(test)]
pub(crate) mod tests;
