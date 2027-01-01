//! Removal of a directory tree that never enters a mount and never removes
//! anything below one. It looks through the whole tree first, so a mount it
//! finds there leaves the tree as it was, and then checks again while it
//! removes. It unmounts nothing.
//!
//! A mount is told by the mount number of an open descriptor, `mnt_id` in
//! `/proc/self/fdinfo`. The device number cannot do this: a bind mount from the
//! same file system has the number of its surroundings, and a btrfs subvolume
//! that is no mount has its own.
//!
//! Only mounts of the caller's own mount namespace are seen. A directory that
//! another process moves out of the tree while it is being removed is still
//! emptied.

use std::ffi::{OsStr, OsString};
use std::fs::File;
use std::io;
use std::os::fd::AsRawFd;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::time::Instant;

use nix::dir::Dir;
use nix::errno::Errno;
use nix::fcntl::{OFlag, openat};
use nix::sys::stat::Mode;
use nix::unistd::{UnlinkatFlags, unlinkat};
use pplx_space_procfs::fdinfo::parse_fdinfo_mount_id;

/// Each level holds one descriptor and one stack frame; no sane tree is this
/// deep.
const MAX_DEPTH: usize = 512;
const DIRECTORY: OFlag = OFlag::O_RDONLY
    .union(OFlag::O_DIRECTORY)
    .union(OFlag::O_NOFOLLOW)
    .union(OFlag::O_CLOEXEC);
/// Pins a name of any type without opening what it names.
const PINNED: OFlag = OFlag::O_PATH
    .union(OFlag::O_NOFOLLOW)
    .union(OFlag::O_CLOEXEC);

/// Why a tree was not, or not wholly, removed. A path starts with the name
/// that the caller gave.
#[derive(Debug, thiserror::Error)]
pub enum SameMountError {
    /// Something is mounted at `path`.
    #[error("{} is a mount point", path.display())]
    Mounted { path: PathBuf },
    /// A call failed, so it is not known what `path` is.
    #[error("{op} {}: {source}", path.display())]
    Io {
        op: &'static str,
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    /// The top of the tree is a file, a link or another non-directory.
    #[error("{} is not a directory", path.display())]
    NotADirectory { path: PathBuf },
    /// The name is not one component of a path.
    #[error("{} is not a file name", path.display())]
    Name { path: PathBuf },
    /// One of the caller's [`Limits`] was reached at `path`.
    #[error("{limit} limit reached at {}", path.display())]
    Limit { path: PathBuf, limit: &'static str },
}

impl SameMountError {
    fn io(op: &'static str, path: &Path, source: impl Into<io::Error>) -> Self {
        Self::Io {
            op,
            path: path.to_path_buf(),
            source: source.into(),
        }
    }
}

/// How much work one call may do. The default bounds only the depth.
#[derive(Debug, Clone)]
pub struct Limits {
    /// Names below the top, counted anew in each pass.
    pub entries: Option<u64>,
    /// No name is listed at or after this time.
    pub deadline: Option<Instant>,
    /// Directories below the top, one inside the other.
    pub depth: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            entries: None,
            deadline: None,
            depth: MAX_DEPTH,
        }
    }
}

/// What the hook of [`remove_tree`] did with a directory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Visit {
    /// The hook removed the directory and its name, with all it held.
    Handled,
    /// Remove it name by name.
    Walk,
}

/// The one place that tells which mount an open descriptor is on. For callers
/// that walk a tree on their own.
pub fn mount_number(file: &File) -> io::Result<u64> {
    let info = std::fs::read_to_string(format!("/proc/self/fdinfo/{}", file.as_raw_fd()))?;
    parse_fdinfo_mount_id(&info)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "fdinfo has no mnt_id"))
}

/// Opens the directory `name` of `parent`, unless something is mounted there.
/// A link is not followed. For callers that walk a tree on their own.
pub fn open_dir_same_mount(parent: &File, name: &OsStr) -> Result<File, SameMountError> {
    let limits = Limits::default();
    let walk = Walk::new(&mount_number, parent, name, &limits)?;
    walk.open(parent, name, Path::new(name), DIRECTORY)
}

/// Looks through the tree `name` of `parent` and changes nothing. `Ok(false)`
/// says that there is no such name; `Ok(true)` that no mount was found on the
/// top or below it.
pub fn look(parent: &File, name: &OsStr, limits: &Limits) -> Result<bool, SameMountError> {
    look_with(&mount_number, parent, name, limits)
}

/// Removes the directory `name` of `parent` with all below it, after [`look`]
/// found no mount. `Ok(false)` says that there was no such name.
///
/// `hook` is given each directory, the top first, before it is listed. It may
/// remove it whole; a mount that is made below such a directory after the
/// first pass is then the hook's concern.
///
/// A name that has gone meanwhile is passed over, in both passes. Any other
/// failure to open, check or remove a name stops the removal. What was removed
/// by then stays removed.
///
/// A mount made over a directory that is already being removed is not entered:
/// the files of the tree beneath it go, and its name stays.
///
/// The caller must own the tree while it is being removed: another writer
/// could swap a name between the check and the unlink.
pub fn remove_tree(
    parent: &File,
    name: &OsStr,
    limits: &Limits,
    hook: &mut dyn FnMut(&File) -> io::Result<Visit>,
) -> Result<bool, SameMountError> {
    remove_with(&mount_number, parent, name, limits, hook)
}

type MountNumber<'a> = &'a dyn Fn(&File) -> io::Result<u64>;

fn look_with(
    number: MountNumber<'_>,
    parent: &File,
    name: &OsStr,
    limits: &Limits,
) -> Result<bool, SameMountError> {
    let mut walk = Walk::new(number, parent, name, limits)?;
    let path = Path::new(name);
    let Some(top) = walk.top(parent, name, path)? else {
        return Ok(false);
    };
    walk.look_below(&top, path, 0)?;
    Ok(true)
}

fn remove_with(
    number: MountNumber<'_>,
    parent: &File,
    name: &OsStr,
    limits: &Limits,
    hook: &mut dyn FnMut(&File) -> io::Result<Visit>,
) -> Result<bool, SameMountError> {
    if !look_with(number, parent, name, limits)? {
        return Ok(false);
    }
    let mut walk = Walk::new(number, parent, name, limits)?;
    let path = Path::new(name);
    let Some(top) = walk.top(parent, name, path)? else {
        return Ok(false);
    };
    walk.remove(parent, name, top, path, 0, hook)?;
    Ok(true)
}

/// `None` for a name that was there and has gone: nothing is left to do for
/// it. Only the calls that look up a name can say so.
fn unless_gone<T>(result: Result<T, SameMountError>) -> Result<Option<T>, SameMountError> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(SameMountError::Io {
            op: "open" | "list" | "remove",
            source,
            ..
        }) if source.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

/// One pass over a tree.
struct Walk<'a> {
    number: MountNumber<'a>,
    /// The mount of the directory that holds the top.
    mount: u64,
    limits: &'a Limits,
    entries: u64,
}

impl<'a> Walk<'a> {
    fn new(
        number: MountNumber<'a>,
        parent: &File,
        name: &OsStr,
        limits: &'a Limits,
    ) -> Result<Self, SameMountError> {
        let path = Path::new(name);
        if matches!(name.as_bytes(), b"" | b"." | b"..") || name.as_bytes().contains(&b'/') {
            return Err(SameMountError::Name {
                path: path.to_path_buf(),
            });
        }
        let mount = number(parent)
            .map_err(|error| SameMountError::io("read the mount number above", path, error))?;
        Ok(Self {
            number,
            mount,
            limits,
            entries: 0,
        })
    }

    /// Refuses a descriptor that is on another mount than the tree's parent.
    fn check(&self, file: &File, path: &Path) -> Result<(), SameMountError> {
        let number = (self.number)(file)
            .map_err(|error| SameMountError::io("read the mount number of", path, error))?;
        if number != self.mount {
            return Err(SameMountError::Mounted {
                path: path.to_path_buf(),
            });
        }
        Ok(())
    }

    fn open(
        &self,
        directory: &File,
        name: &OsStr,
        path: &Path,
        flags: OFlag,
    ) -> Result<File, SameMountError> {
        let file = openat(directory, name, flags, Mode::empty())
            .map(File::from)
            .map_err(|errno| SameMountError::io("open", path, errno))?;
        self.check(&file, path)?;
        Ok(file)
    }

    fn is_directory(
        &self,
        directory: &File,
        name: &OsStr,
        path: &Path,
    ) -> Result<bool, SameMountError> {
        let metadata = self
            .open(directory, name, path, PINNED)?
            .metadata()
            .map_err(|error| SameMountError::io("stat", path, error))?;
        Ok(metadata.is_dir())
    }

    /// The top, opened and checked; `None` if there is no such name.
    fn top(
        &self,
        parent: &File,
        name: &OsStr,
        path: &Path,
    ) -> Result<Option<File>, SameMountError> {
        let pinned = match openat(parent, name, PINNED, Mode::empty()) {
            Ok(fd) => File::from(fd),
            Err(Errno::ENOENT) => return Ok(None),
            Err(errno) => return Err(SameMountError::io("open", path, errno)),
        };
        self.check(&pinned, path)?;
        let metadata = pinned
            .metadata()
            .map_err(|error| SameMountError::io("stat", path, error))?;
        if !metadata.is_dir() {
            return Err(SameMountError::NotADirectory {
                path: path.to_path_buf(),
            });
        }
        unless_gone(self.open(parent, name, path, DIRECTORY))
    }

    /// The names in `directory`, sorted, so that the order is the same on
    /// every file system.
    fn names(
        &mut self,
        directory: &File,
        path: &Path,
        depth: usize,
    ) -> Result<Vec<OsString>, SameMountError> {
        let limit = |limit| SameMountError::Limit {
            path: path.to_path_buf(),
            limit,
        };
        if depth > self.limits.depth {
            return Err(limit("depth"));
        }
        let listed = self.open(directory, OsStr::new("."), path, DIRECTORY)?;
        let mut listed =
            Dir::from_fd(listed.into()).map_err(|errno| SameMountError::io("list", path, errno))?;
        let mut names = Vec::new();
        for entry in listed.iter() {
            let entry = entry.map_err(|errno| SameMountError::io("list", path, errno))?;
            let name = entry.file_name().to_bytes();
            if name == b"." || name == b".." {
                continue;
            }
            self.entries += 1;
            if self.limits.entries.is_some_and(|most| self.entries > most) {
                return Err(limit("entries"));
            }
            if self
                .limits
                .deadline
                .is_some_and(|deadline| Instant::now() >= deadline)
            {
                return Err(limit("deadline"));
            }
            names.push(OsStr::from_bytes(name).to_os_string());
        }
        names.sort_unstable();
        Ok(names)
    }

    fn look_below(
        &mut self,
        directory: &File,
        path: &Path,
        depth: usize,
    ) -> Result<(), SameMountError> {
        for name in unless_gone(self.names(directory, path, depth))?.unwrap_or_default() {
            let path = path.join(&name);
            if unless_gone(self.is_directory(directory, &name, &path))? == Some(true)
                && let Some(child) = unless_gone(self.open(directory, &name, &path, DIRECTORY))?
            {
                self.look_below(&child, &path, depth + 1)?;
            }
        }
        Ok(())
    }

    /// Removes the checked directory `opened`, which is `name` of `parent`.
    fn remove(
        &mut self,
        parent: &File,
        name: &OsStr,
        opened: File,
        path: &Path,
        depth: usize,
        hook: &mut dyn FnMut(&File) -> io::Result<Visit>,
    ) -> Result<(), SameMountError> {
        match hook(&opened).map_err(|error| SameMountError::io("hand over", path, error))? {
            Visit::Handled => return Ok(()),
            Visit::Walk => {}
        }
        for child in unless_gone(self.names(&opened, path, depth))?.unwrap_or_default() {
            let path = path.join(&child);
            match unless_gone(self.is_directory(&opened, &child, &path))? {
                Some(true) => {
                    if let Some(directory) =
                        unless_gone(self.open(&opened, &child, &path, DIRECTORY))?
                    {
                        self.remove(&opened, &child, directory, &path, depth + 1, hook)?;
                    }
                }
                Some(false) => {
                    unless_gone(unlink(&opened, &child, &path, UnlinkatFlags::NoRemoveDir))?;
                }
                None => {}
            }
        }
        drop(opened);
        unless_gone(unlink(parent, name, path, UnlinkatFlags::RemoveDir))?;
        Ok(())
    }
}

/// The kernel refuses to remove a mount point of this mount namespace, which
/// covers one that was made after the check.
fn unlink(
    directory: &File,
    name: &OsStr,
    path: &Path,
    flags: UnlinkatFlags,
) -> Result<(), SameMountError> {
    unlinkat(directory, name, flags).map_err(|errno| match errno {
        Errno::EBUSY => SameMountError::Mounted {
            path: path.to_path_buf(),
        },
        errno => SameMountError::io("remove", path, errno),
    })
}

#[cfg(test)]
mod tests;
