//! Replaces a file atomically through its parent directory's descriptor, so a
//! reader of the destination name sees the old file or the complete new one,
//! and swaps two names in one directory atomically.
use std::ffi::OsStr;
use std::fs::File;
use std::io;
use std::os::unix::ffi::OsStrExt as _;
use std::path::{Component, Path};

use nix::fcntl::{OFlag, openat};
use nix::sys::stat::Mode;
use nix::unistd::{UnlinkatFlags, unlinkat};

/// Whether [`write_at`] syncs what it writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Durability {
    /// Syncs the temporary file before the rename and the parent directory
    /// after it, so once [`write_at`] returns `Ok` the new file survives a
    /// crash under the destination name.
    Durable,
    /// Skips both syncs. While the system runs, the replacement is as atomic
    /// as with [`Durability::Durable`]; after a crash, the destination name
    /// may hold the old file, or the new file without some of what was written.
    Ephemeral,
}

/// Which argument [`write_at`] refused or which step of it failed. Every
/// variant except `SyncDirectory` leaves the destination name as it was: a
/// failed rename changes nothing.
#[derive(Debug, thiserror::Error)]
pub enum AtomicWriteError<E> {
    /// `temporary_prefix` contains `/` or NUL; nothing was created.
    #[error("refused temporary file prefix")]
    InvalidPrefix,
    /// `name` is not exactly one normal path component, or contains NUL;
    /// nothing was created.
    #[error("refused destination name")]
    InvalidName,
    /// Creating the temporary file failed; nothing was created.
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

/// Replaces `name` in `parent` with a new file that `write` fills.
///
/// Creates an exclusive temporary file in `parent`, named `temporary_prefix`,
/// a v7 UUID and `.tmp`, with mode `0o600` less the umask, and hands it to
/// `write`. With [`Durability::Durable`] it then syncs the file. It renames
/// the file over `name` and, when durable, syncs `parent`.
///
/// Before creating anything, it refuses a `temporary_prefix` that contains
/// `/` or NUL with [`AtomicWriteError::InvalidPrefix`], and a `name` that is
/// not exactly one normal path component (empty, `.`, `..`, or containing
/// `/`) or contains NUL with [`AtomicWriteError::InvalidName`].
///
/// If `name` is a symlink, the rename replaces the link, never its target.
/// If the writer, the file sync or the rename fails, the temporary name is
/// unlinked, best effort; if that unlink fails too, the temporary file stays
/// in `parent` under that name. If the directory sync fails, the new file is
/// already at `name` and stays there. A crash before the rename can leave the
/// temporary file in `parent`, and nothing here removes it later.
///
/// Returns the temporary file's read-write descriptor, which after the rename
/// is the new inode `name` holds: later changes made through it, such as
/// permissions, reach the new file even if `name` is replaced again.
pub fn write_at<E>(
    parent: &File,
    name: &OsStr,
    temporary_prefix: &str,
    durability: Durability,
    write: impl FnOnce(&File) -> Result<(), E>,
) -> Result<File, AtomicWriteError<E>> {
    use AtomicWriteError::{
        CreateTemporary, InvalidName, InvalidPrefix, Rename, SyncDirectory, SyncFile, Write,
    };
    if temporary_prefix.contains(['/', '\0']) {
        return Err(InvalidPrefix);
    }
    if !is_one_normal_component(name) {
        return Err(InvalidName);
    }
    let temporary = format!("{temporary_prefix}{}.tmp", uuid::Uuid::now_v7());
    let output = File::from(
        openat(
            parent,
            temporary.as_str(),
            OFlag::O_RDWR | OFlag::O_CREAT | OFlag::O_EXCL | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC,
            Mode::from_bits_truncate(0o600),
        )
        .map_err(CreateTemporary)?,
    );
    let result = (|| {
        write(&output).map_err(Write)?;
        if matches!(durability, Durability::Durable) {
            output.sync_all().map_err(SyncFile)?;
        }
        nix::fcntl::renameat(parent, temporary.as_str(), parent, name).map_err(Rename)?;
        if matches!(durability, Durability::Durable) {
            parent.sync_all().map_err(SyncDirectory)?;
        }
        Ok(())
    })();
    if let Err(error) = result {
        let _ = unlinkat(parent, temporary.as_str(), UnlinkatFlags::NoRemoveDir);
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
