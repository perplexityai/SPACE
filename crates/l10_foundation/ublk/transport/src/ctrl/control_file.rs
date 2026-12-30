//! The open of a control device at a path that the caller names.

use std::fs::{File, OpenOptions};
use std::io;
use std::os::fd::AsRawFd;
use std::os::unix::fs::{FileTypeExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};

use super::{CTRL_PATH, CtrlOpenError, open_ctrl_file};

/// The major number of every misc device of the kernel: `MISC_MAJOR`.
const MISC_MAJOR: u32 = 10;
/// The minor numbers of the misc devices, one line of number and name each.
const MISC_LIST: &str = "/proc/misc";
/// The name of the control device in that list.
const CONTROL_NAME: &str = "ublk-control";

/// Why there is no control handle on a path. Only [`Open`](Self::Open) and
/// [`List`](Self::List) come from a call to the kernel that failed; the others
/// are refusals, and what the path names was not opened for I/O.
#[derive(Debug, thiserror::Error)]
pub enum CtrlPathError {
    #[error(transparent)]
    Open(#[from] CtrlOpenError),
    #[error("{} is a symbolic link, which is not followed", path.display())]
    Symlink { path: PathBuf },
    #[error("{} is not a character device", path.display())]
    NotCharDevice { path: PathBuf },
    /// The numbers are those of the file. `control_minor` is the minor number
    /// of the control device, with the major number 10.
    #[error(
        "{} is the character device {major}:{minor}, not the ublk control device {MISC_MAJOR}:{control_minor}",
        path.display()
    )]
    OtherDevice {
        path: PathBuf,
        major: u32,
        minor: u32,
        control_minor: u32,
    },
    /// The kernel lists no control device: the ublk driver is not there.
    #[error("{} is not the ublk control device: the kernel lists none", path.display())]
    NoControlDevice { path: PathBuf },
    #[error("the numbers of the misc devices are not read from {}", path.display())]
    List {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
}

impl CtrlPathError {
    /// The error of a `build`, whose path the caller did not name.
    pub(super) fn into_open_error(self) -> CtrlOpenError {
        match self {
            Self::Open(error) => error,
            refused => CtrlOpenError {
                path: PathBuf::from(CTRL_PATH),
                source: io::Error::other(refused),
            },
        }
    }
}

/// Opens the control device at `path` for reading and writing, and nothing
/// else: another device could act on its open.
pub(super) fn open_control_device(path: &Path) -> Result<File, CtrlPathError> {
    open_listed(path, MISC_MAJOR, Path::new(MISC_LIST))
}

fn open_listed(path: &Path, control_major: u32, list: &Path) -> Result<File, CtrlPathError> {
    let failed = |source| CtrlOpenError {
        path: path.to_path_buf(),
        source,
    };
    // Names the file and does not open what it stands for. With `O_NOFOLLOW` it
    // names a symbolic link itself.
    let named = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_PATH | libc::O_NOFOLLOW)
        .open(path)
        .map_err(failed)?;
    let meta = named.metadata().map_err(failed)?;
    let path_buf = || path.to_path_buf();
    if meta.file_type().is_symlink() {
        return Err(CtrlPathError::Symlink { path: path_buf() });
    }
    if !meta.file_type().is_char_device() {
        return Err(CtrlPathError::NotCharDevice { path: path_buf() });
    }
    let listed = std::fs::read_to_string(list).map_err(|source| CtrlPathError::List {
        path: list.to_path_buf(),
        source,
    })?;
    let control_minor = control_minor(&listed);
    let control_minor =
        control_minor.ok_or_else(|| CtrlPathError::NoControlDevice { path: path_buf() })?;
    let (major, minor) = (libc::major(meta.rdev()), libc::minor(meta.rdev()));
    if (major, minor) != (control_major, control_minor) {
        return Err(CtrlPathError::OtherDevice {
            path: path_buf(),
            major,
            minor,
            control_minor,
        });
    }
    // The file that was looked at, also when the path names another one by now.
    let same = format!("/proc/self/fd/{}", named.as_raw_fd());
    open_ctrl_file(Path::new(&same)).map_err(|error| failed(error.source).into())
}

/// The minor number of the control device in the list of the kernel.
fn control_minor(list: &str) -> Option<u32> {
    list.lines().find_map(|line| {
        let (minor, name) = line.trim().split_once(' ')?;
        (name == CONTROL_NAME).then(|| minor.parse().ok())?
    })
}
