//! The mark that a layer file carries once its bytes were hashed: an extended
//! attribute with the digest and the file's inode, size and time of change. A
//! file with no mark that holds is hashed again, also on a file system that
//! takes no extended attribute.
//!
//! The change time of the inode is no part of the mark: a hard link, a rename
//! and the setting of the mark itself move it.

use std::fs::File;
use std::io;
use std::os::unix::fs::MetadataExt;

use rustix::fs::{XattrFlags, fgetxattr, fremovexattr, fsetxattr};
use rustix::io::Errno;

const NAME: &str = "user.pplx.space.layer";
/// The mode that a file with a write bit for the time of its mark is to have.
const MODE: &str = "user.pplx.space.layer-mode";

/// What tells one state of one file from another.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Identity {
    pub(crate) regular: bool,
    pub(crate) size: u64,
    inode: u64,
    modified: (i64, i64),
    changed: (i64, i64),
}

impl Identity {
    pub(crate) fn of(file: &File) -> io::Result<Self> {
        let found = file.metadata()?;
        Ok(Self {
            regular: found.is_file(),
            size: found.len(),
            inode: found.ino(),
            modified: (found.mtime(), found.mtime_nsec()),
            changed: (found.ctime(), found.ctime_nsec()),
        })
    }

    fn mark(&self, digest: &str) -> String {
        let (seconds, nanos) = self.modified;
        format!(
            "v1 {digest} {} {} {seconds}.{nanos:09}",
            self.inode, self.size
        )
    }
}

/// Whether the file carries the mark of each of `digests`, of which there is at
/// least one, for the state `identity`.
pub(crate) fn holds(file: &File, identity: &Identity, digests: &[&str]) -> bool {
    let mut value = [0u8; 256];
    let Ok(length) = fgetxattr(file, NAME, &mut value[..]) else {
        return false;
    };
    let value = value.get(..length);
    !digests.is_empty()
        && digests
            .iter()
            .all(|digest| value == Some(identity.mark(digest).as_bytes()))
}

/// Marks the file as hashed to `digest` in the state `identity`.
pub(crate) fn set(file: &File, identity: &Identity, digest: &str) -> io::Result<()> {
    let mark = identity.mark(digest);
    fsetxattr(file, NAME, mark.as_bytes(), XattrFlags::empty()).map_err(io::Error::from)
}

/// Records the mode that the file is to have. The file must be writable.
pub(crate) fn record_mode(file: &File, mode: u32) -> io::Result<()> {
    let mode = format!("{mode:o}");
    fsetxattr(file, MODE, mode.as_bytes(), XattrFlags::empty()).map_err(io::Error::from)
}

/// The mode that [`record_mode`] recorded, if any. Only an attribute that is
/// not there, or a file system that takes none, says that there is none: any
/// other failure of the read is an error.
pub(crate) fn recorded_mode(file: &File) -> io::Result<Option<u32>> {
    let mut value = [0u8; 16];
    let length = match fgetxattr(file, MODE, &mut value[..]) {
        Ok(length) => length,
        Err(Errno::NODATA | Errno::OPNOTSUPP) => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let value = value.get(..length);
    let value = value.and_then(|value| std::str::from_utf8(value).ok());
    Ok(value.and_then(|value| u32::from_str_radix(value, 8).ok()))
}

pub(crate) fn remove(file: &File) -> io::Result<()> {
    fremovexattr(file, NAME).map_err(io::Error::from)
}
