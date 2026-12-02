//! Replaces a file atomically through its parent directory's descriptor, so a
//! reader of the destination name sees the old file or the complete new one,
//! and swaps two names in one directory atomically. Unix only.
use std::ffi::{OsStr, OsString};
use std::fs::File;
use std::io;
use std::os::unix::ffi::OsStrExt as _;
use std::path::{Component, Path};

use nix::fcntl::{OFlag, openat};
use nix::sys::stat::Mode;
use nix::unistd::{UnlinkatFlags, unlinkat};

/// Whether [`write_at_with`] syncs what it writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Durability {
    /// Syncs the temporary file before the rename and the parent directory
    /// after it, so once [`write_at_with`] returns `Ok` the new file survives a
    /// crash under the destination name.
    Durable,
    /// Skips both syncs. While the system runs, the replacement is as atomic
    /// as with [`Durability::Durable`]; after a crash, the destination name
    /// may hold the old file, or the new file without some of what was written.
    Ephemeral,
}

/// Which argument [`write_at_with`] refused or which step of it failed.
/// Every variant except `SyncDirectory` leaves the destination name as it
/// was: a failed rename changes nothing.
#[derive(Debug, thiserror::Error)]
pub enum AtomicWriteError<E> {
    /// The temporary name was refused: a prefix or suffix contains `/` or
    /// NUL, or a fixed name is not exactly one normal path component,
    /// contains NUL or equals the destination name; nothing was created.
    #[error("refused temporary file name")]
    InvalidTemporaryName,
    /// `name` is not exactly one normal path component, or contains NUL;
    /// nothing was created.
    #[error("refused destination name")]
    InvalidName,
    /// Unlinking a file left at a fixed temporary name, or creating the
    /// temporary file, failed; nothing was created.
    #[error("create temporary file")]
    CreateTemporary(#[source] nix::errno::Errno),
    /// The caller's writer failed; the temporary file was removed, best effort.
    #[error("write temporary file")]
    Write(#[source] E),
    /// Syncing the temporary file failed; it was removed, best effort.
    #[error("sync temporary file")]
    SyncFile(#[source] io::Error),
    /// The rename failed; the temporary file was removed, best effort.
    #[error("rename temporary file over destination")]
    Rename(#[source] nix::errno::Errno),
    /// The rename landed, so the destination name already holds the new file,
    /// but syncing the parent directory failed: the replacement may not
    /// survive a crash.
    #[error("sync parent directory")]
    SyncDirectory(#[source] io::Error),
}

/// How [`write_at_with`] names its temporary file, and the mode it creates
/// the file with.
#[derive(Debug, Clone, Copy)]
pub struct WriteOptions<'a> {
    temporary: TemporaryName<'a>,
    mode: u32,
}

#[derive(Debug, Clone, Copy)]
enum TemporaryName<'a> {
    Unique { prefix: &'a str, suffix: &'a str },
    Fixed(&'a OsStr),
}

impl<'a> WriteOptions<'a> {
    /// Names the temporary file `prefix`, a hyphenated v7 UUID and `suffix`,
    /// and creates it exclusively, with mode `0o600`.
    pub const fn unique(prefix: &'a str, suffix: &'a str) -> Self {
        Self {
            temporary: TemporaryName::Unique { prefix, suffix },
            mode: 0o600,
        }
    }

    /// Names the temporary file exactly `name`, with mode `0o600`. A file
    /// that an earlier interrupted write left at `name` is unlinked first,
    /// never followed, and `name` is then created exclusively. A directory
    /// at `name` is never removed: its unlink fails, which
    /// [`write_at_with`] reports as [`AtomicWriteError::CreateTemporary`]
    /// without calling the writer or changing anything in the directory.
    ///
    /// Two writes that use the same fixed name in one directory at once
    /// break [`write_at_with`]'s guarantees: each can unlink the other's
    /// temporary file, and one can rename the other's unfinished file over
    /// its own destination, so a reader can see a partly written file and a
    /// write can return `Ok` when its own bytes are not the ones at the
    /// destination. The caller must serialise them, across processes as
    /// well as threads.
    ///
    /// `name` must differ from the destination name: [`write_at_with`]
    /// refuses one equal to it, byte for byte, since unlinking it would
    /// remove the destination. The comparison is of bytes only: on a
    /// filesystem that treats differently spelled names as one entry (a
    /// case-insensitive one, for example), `name` must not be another
    /// spelling of the destination name.
    pub const fn fixed(name: &'a OsStr) -> Self {
        Self {
            temporary: TemporaryName::Fixed(name),
            mode: 0o600,
        }
    }

    /// Creates the temporary file with `mode` less the umask instead of
    /// `0o600`; bits outside `0o7777` are ignored.
    pub const fn mode(self, mode: u32) -> Self {
        Self { mode, ..self }
    }
}

/// Replaces `name` in `parent` with a new file that `write` fills.
///
/// [`write_at_with`] with [`WriteOptions::unique`]`(temporary_prefix, ".tmp")`:
/// the temporary file is named `temporary_prefix`, a v7 UUID and `.tmp`, with
/// mode `0o600` less the umask.
pub fn write_at<E>(
    parent: &File,
    name: &OsStr,
    temporary_prefix: &str,
    durability: Durability,
    write: impl FnOnce(&File) -> Result<(), E>,
) -> Result<File, AtomicWriteError<E>> {
    write_at_with(
        parent,
        name,
        WriteOptions::unique(temporary_prefix, ".tmp"),
        durability,
        write,
    )
}

/// Replaces `name` in `parent` with a new file that `write` fills.
///
/// Creates an exclusive temporary file in `parent`, named and with the mode
/// that `options` gives, and hands it to `write`. With
/// [`Durability::Durable`] it then syncs the file. It renames the file over
/// `name` and, when durable, syncs `parent`.
///
/// Before creating anything, it refuses a temporary name that `options`
/// cannot give safely with [`AtomicWriteError::InvalidTemporaryName`], and a
/// `name` that is not exactly one normal path component (empty, `.`, `..`,
/// or containing `/`) or contains NUL with [`AtomicWriteError::InvalidName`].
///
/// If `name` is a symlink, the rename replaces the link, never its target.
/// If the writer, the file sync or the rename fails, the temporary name is
/// unlinked, best effort; if that unlink fails too, the temporary file stays
/// in `parent` under that name. If the directory sync fails, the new file is
/// already at `name` and stays there. A crash before the rename can leave the
/// temporary file in `parent`; a later write with the same fixed name
/// removes it, and nothing here removes a unique one.
///
/// Returns the temporary file's read-write descriptor, which after the rename
/// is the new inode `name` holds: later changes made through it, such as
/// permissions, reach the new file even if `name` is replaced again.
pub fn write_at_with<E>(
    parent: &File,
    name: &OsStr,
    options: WriteOptions<'_>,
    durability: Durability,
    write: impl FnOnce(&File) -> Result<(), E>,
) -> Result<File, AtomicWriteError<E>> {
    use AtomicWriteError::{
        CreateTemporary, InvalidName, InvalidTemporaryName, Rename, SyncDirectory, SyncFile, Write,
    };
    let valid_temporary = match options.temporary {
        TemporaryName::Unique { prefix, suffix } => {
            !prefix.contains(['/', '\0']) && !suffix.contains(['/', '\0'])
        }
        TemporaryName::Fixed(fixed) => is_one_normal_component(fixed) && fixed != name,
    };
    if !valid_temporary {
        return Err(InvalidTemporaryName);
    }
    if !is_one_normal_component(name) {
        return Err(InvalidName);
    }
    let temporary = match options.temporary {
        TemporaryName::Unique { prefix, suffix } => {
            OsString::from(format!("{prefix}{}{suffix}", uuid::Uuid::now_v7()))
        }
        TemporaryName::Fixed(fixed) => {
            match unlinkat(parent, fixed, UnlinkatFlags::NoRemoveDir) {
                Ok(()) | Err(nix::errno::Errno::ENOENT) => {}
                Err(error) => return Err(CreateTemporary(error)),
            }
            fixed.to_os_string()
        }
    };
    let output = File::from(
        openat(
            parent,
            temporary.as_os_str(),
            OFlag::O_RDWR | OFlag::O_CREAT | OFlag::O_EXCL | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC,
            Mode::from_bits_truncate((options.mode & 0o7777) as nix::libc::mode_t),
        )
        .map_err(CreateTemporary)?,
    );
    let result = (|| {
        write(&output).map_err(Write)?;
        if matches!(durability, Durability::Durable) {
            output.sync_all().map_err(SyncFile)?;
        }
        nix::fcntl::renameat(parent, temporary.as_os_str(), parent, name).map_err(Rename)?;
        if matches!(durability, Durability::Durable) {
            parent.sync_all().map_err(SyncDirectory)?;
        }
        Ok(())
    })();
    if let Err(error) = result {
        let _ = unlinkat(parent, temporary.as_os_str(), UnlinkatFlags::NoRemoveDir);
        return Err(error);
    }
    Ok(output)
}

fn is_one_normal_component(name: &OsStr) -> bool {
    if name.as_bytes().contains(&0) {
        return false;
    }
    let mut components = Path::new(name).components();
    matches!(
        (components.next(), components.next()),
        (Some(Component::Normal(only)), None) if only == name
    )
}

/// Atomically swaps the entries `from` and `to` in `parent`; both must exist,
/// and a symlink at either is swapped, not followed. A `from` or `to` that is
/// not exactly one normal path component, or contains NUL, fails with
/// [`io::ErrorKind::InvalidInput`] before the system call. On targets other
/// than Linux and macOS it fails with [`io::ErrorKind::Unsupported`].
pub fn exchange(parent: &File, from: &OsStr, to: &OsStr) -> io::Result<()> {
    if !is_one_normal_component(from) || !is_one_normal_component(to) {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        rustix::fs::renameat_with(parent, from, parent, to, rustix::fs::RenameFlags::EXCHANGE)
            .map_err(Into::into)
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = (parent, from, to);
        Err(io::ErrorKind::Unsupported.into())
    }
}

#[cfg(test)]
mod tests;
