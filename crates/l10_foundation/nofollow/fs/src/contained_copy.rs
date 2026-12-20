//! Symlink-rejecting, descriptor-relative, atomic file staging beneath a
//! root directory.
//!
//! An unprivileged caller may hand a privileged (root) copier paths to copy —
//! sources the caller staged, a staging dir it publishes from. A lexical
//! containment check on those paths cannot stop a compromised caller from
//! planting a symlink, hard link, or FIFO *below* the root (it can write the
//! tree beneath the root and rename entries in it), turning a root-privileged
//! copy into an arbitrary host read, an arbitrary host write, or an indefinite
//! blocking open.
//!
//! [`stage_file_contained`] closes those holes:
//!
//! - **Parents resolved descriptor-relative, symlinks rejected.** Both
//!   endpoints' parent directories are walked component-by-component from a
//!   descriptor on the root, every step opened with `O_NOFOLLOW` (the
//!   userspace equivalent of `openat2`'s `RESOLVE_BENEATH | RESOLVE_NO_SYMLINKS`,
//!   portable to the macOS dev build). Any swapped directory entry that became
//!   a symlink is refused.
//! - **Source pinned and checked.** The source is opened `O_NOFOLLOW`
//!   (rejects a symlinked final component) with `O_NONBLOCK` (a planted FIFO
//!   fails the regular-file check instead of blocking root's open forever),
//!   must be a regular file, and must not have multiple hard links (a hard
//!   link to a host file outside the root is refused). A pinned, unlinked
//!   inode is safe: no remaining directory entry aliases it.
//! - **Destination written atomically, never opened by its caller-named
//!   path.** The copy lands in a freshly `O_CREAT | O_EXCL` temp file created
//!   in the resolved destination directory and is `renameat`-swapped into
//!   place. So an interrupted copy never leaves a partial file at the
//!   canonical path (a poisoned file a later reader would open), a FIFO or
//!   symlink sitting at the destination name cannot wedge or redirect the
//!   write (that name is never opened for writing; rename replaces it), and a
//!   `src == dst` request degrades to a content-preserving rewrite instead of
//!   the truncate-before-read that would destroy the source.
//!
//! Data moves via `FICLONE` (instant, sparse-preserving reflink on btrfs) with
//! a hole-preserving `SEEK_DATA`/`SEEK_HOLE` byte copy as the non-CoW-filesystem
//! fallback — staged files can be large sparse images, so a hole-blind copy
//! would materialize gigabytes of zeros.

use std::ffi::{OsStr, OsString};
use std::fs::File;
use std::io;
use std::os::fd::OwnedFd;
use std::os::unix::fs::MetadataExt;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use nix::fcntl::{OFlag, open, openat};
use nix::sys::stat::Mode;

/// Per-process counter making staging temp file names unique.
static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, thiserror::Error)]
pub enum ContainedCopyError {
    /// The path lexically escapes the root, contains a non-normal component,
    /// hits a symlink during resolution, or names a file that isn't a
    /// regular file without multiple links, or, for [`stage_disk_file_contained`],
    /// an empty one. These are violations by the (untrusted) caller, not I/O
    /// luck.
    #[error("{path} escapes containment under {root}: {detail}")]
    Escape {
        root: PathBuf,
        path: PathBuf,
        detail: String,
    },
    #[error("{op} {path}: {source}")]
    Io {
        op: &'static str,
        path: PathBuf,
        #[source]
        source: io::Error,
    },
}

impl ContainedCopyError {
    fn escape(root: &Path, path: &Path, detail: impl Into<String>) -> Self {
        Self::Escape {
            root: root.to_path_buf(),
            path: path.to_path_buf(),
            detail: detail.into(),
        }
    }

    fn io(op: &'static str, path: &Path, source: io::Error) -> Self {
        Self::Io {
            op,
            path: path.to_path_buf(),
            source,
        }
    }
}

/// Copy the regular file at `src` to `dst`, both resolved strictly beneath
/// `root` with symlinks rejected at every component and hard-linked sources
/// refused. The write is atomic: it lands in a temp file in `dst`'s directory
/// and is renamed into place, so a partial copy never appears at `dst` and a
/// special file planted at the `dst` name cannot redirect or wedge it. A fresh
/// destination inherits the source's permission bits (masked to `0o666`,
/// further reduced by the umask).
/// Return the copied inode's descriptor for caller-owned publication permissions.
/// Blocking — call from `spawn_blocking`.
pub fn stage_file_contained(
    root: &Path,
    src: &Path,
    dst: &Path,
) -> Result<File, ContainedCopyError> {
    stage_contained(root, src, dst, false)
}

/// [`stage_file_contained`] for a disk file, such as an encrypted COW, that
/// is never empty: an empty source is refused on the descriptor the copy
/// reads, before anything replaces `dst`, so a retry finds `dst` as it was.
/// Blocking — call from `spawn_blocking`.
pub fn stage_disk_file_contained(
    root: &Path,
    src: &Path,
    dst: &Path,
) -> Result<File, ContainedCopyError> {
    stage_contained(root, src, dst, true)
}

/// Open the file at `path` (absolute, beneath `root`) read-only, without
/// following a symlink at `root`'s last component or at any component below
/// it. Symlinks above `root` are followed, and `root` is opened again on every
/// call, so the result is what the path names now. `..` is refused; `.`
/// components and repeated or trailing slashes are dropped before the walk.
/// They are dropped from `root` too before it is opened: after `root/` or
/// `root/.` the OS would follow a symlink at `root`. A `..` in `root` is left
/// to the OS, as a link above `root` is, and `path` must spell it the same.
///
/// The last component may be any file type and is opened `O_NONBLOCK`, so a
/// FIFO there cannot block the open: check the type on the returned
/// descriptor, for a regular file with [`require_single_link_regular_file`].
/// The descriptor is for checks and for binding the inode it pins, not for
/// I/O by the caller.
///
/// A symlink below `root`, a `..`, and a path not beneath `root` are
/// [`ContainedCopyError::Escape`]. So is a `root` or a `path` that is not
/// absolute, before anything is opened: a relative pair that matches would
/// otherwise be opened from the working directory. Anything else is
/// [`ContainedCopyError::Io`] with the OS error: a missing file, or a `root`
/// whose own last component is a symlink, however it is spelled (the open of
/// `root` asks for a directory and fails).
pub fn open_contained(root: &Path, path: &Path) -> Result<File, ContainedCopyError> {
    if !root.is_absolute() || !path.is_absolute() {
        return Err(ContainedCopyError::escape(
            root,
            path,
            "the root and the path must be absolute",
        ));
    }
    open_beneath(root, path)
}

/// [`open_contained`] without its refusal of a `root` or a `path` that is not
/// absolute. The copy opens its source with this, so it takes the roots and
/// paths it took before.
fn open_beneath(root: &Path, path: &Path) -> Result<File, ContainedCopyError> {
    let (dir, name) = resolve_parent(root, path)?;
    let fd = openat(
        &dir,
        name.as_os_str(),
        OFlag::O_RDONLY | OFlag::O_NOFOLLOW | OFlag::O_NONBLOCK | OFlag::O_CLOEXEC,
        Mode::empty(),
    )
    .map_err(|errno| walk_error(root, path, path, &dir, &name, errno))?;
    Ok(File::from(fd))
}

/// Refuse `file` unless it is a regular file with no more than one link, and
/// return its metadata. The metadata is read from the open descriptor, not
/// from what `path` names now; `root` and `path` only label the error. A hard
/// link planted inside the root can name an inode whose other name is outside
/// it, which the symlink walk cannot see. An inode with no link left is
/// accepted: no other name aliases it. The error text calls the file
/// "source", as the copy does.
pub fn require_single_link_regular_file(
    root: &Path,
    path: &Path,
    file: &File,
) -> Result<std::fs::Metadata, ContainedCopyError> {
    let meta = file
        .metadata()
        .map_err(|e| ContainedCopyError::io("stat", path, e))?;
    if !meta.is_file() {
        return Err(ContainedCopyError::escape(
            root,
            path,
            "source is not a regular file",
        ));
    }
    if meta.nlink() > 1 {
        return Err(ContainedCopyError::escape(
            root,
            path,
            format!("source has {} hard links; refusing", meta.nlink()),
        ));
    }
    Ok(meta)
}

fn stage_contained(
    root: &Path,
    src: &Path,
    dst: &Path,
    refuse_empty: bool,
) -> Result<File, ContainedCopyError> {
    let src_file = open_beneath(root, src)?;
    let src_meta = require_single_link_regular_file(root, src, &src_file)?;
    if refuse_empty && src_meta.len() == 0 {
        return Err(ContainedCopyError::escape(
            root,
            src,
            "source is empty; refusing to replace the destination with it",
        ));
    }

    // Destination: pin the parent dir; the final name is never opened for
    // writing. Write into an O_EXCL temp and rename it over the name.
    let (dst_dir, dst_name) = resolve_parent(root, dst)?;
    stage_open_file(&src_file, &File::from(dst_dir), &dst_name)
        .map_err(|error| ContainedCopyError::io("stage", dst, error))
}

/// Stage from a pinned source into a pinned destination directory. The final
/// name is replaced, never opened for writing; retries therefore cannot
/// truncate an existing output or follow a destination link. Return the copied
/// inode's descriptor so subsequent ownership changes cannot race a lookup.
/// A source that is not a regular file, or has more than one link, is refused,
/// and `dst_name` must be one file name. The new file takes the source's
/// permission bits masked to `0o666`, less the umask.
/// The descriptor is write-only. The file's data is synced but the rename is
/// not: sync `dst_dir` to make the new name durable.
pub fn stage_open_file(src_file: &File, dst_dir: &File, dst_name: &OsStr) -> io::Result<File> {
    let mut components = Path::new(dst_name).components();
    if !matches!(components.next(), Some(Component::Normal(_))) || components.next().is_some() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "expected one destination file name",
        ));
    }
    let src_meta = src_file.metadata()?;
    // The pinned source may have been unlinked (e.g. a file held only by a
    // bind mount). Reject aliases, not an inode with no remaining names.
    if !src_meta.is_file() || src_meta.nlink() > 1 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "source must be regular and not multiply linked",
        ));
    }
    let create_mode = Mode::from_bits_truncate((src_meta.mode() & 0o666) as libc::mode_t);
    let tmp_name = temp_name();
    let tmp_fd = openat(
        dst_dir,
        tmp_name.as_os_str(),
        OFlag::O_WRONLY | OFlag::O_CREAT | OFlag::O_EXCL | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC,
        create_mode,
    )
    .map_err(io::Error::from)?;
    let tmp_file = File::from(tmp_fd);

    // Copy → fsync → atomic rename; on any failure remove the temp so a
    // partial never survives.
    let staged = (|| -> io::Result<()> {
        copy_on_descriptors(src_file, &tmp_file, src_meta.len())?;
        tmp_file.sync_all()?;
        renameat(dst_dir, &tmp_name, dst_dir, dst_name)
    })();
    if let Err(error) = staged {
        if let Err(cleanup_error) = unlinkat(dst_dir, &tmp_name) {
            tracing::warn!(%cleanup_error, temp = ?tmp_name, "failed to remove incomplete staging file");
        }
        return Err(error);
    }
    Ok(tmp_file)
}

/// A staging temp name in the destination directory. Hidden and namespaced by
/// pid + a monotonic counter so concurrent stages don't collide; `O_EXCL`
/// creation is the ultimate guard.
fn temp_name() -> OsString {
    let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
    OsString::from(format!(".stage-tmp.{}.{seq}", std::process::id()))
}

/// Resolve `path` (absolute, beneath `root`) to `(parent_dir_fd, final_name)`,
/// walking every parent component from a descriptor on `root` with
/// `O_NOFOLLOW`. Symlinks anywhere in the parent chain — including
/// copier-derived segments, whose directory *entry* the caller can still
/// rename — are rejected. Symlinks *above* `root` (e.g. a symlinked ancestor on
/// a development host) are fine: `root` itself comes from the copier, not
/// caller input.
/// The final component is returned unopened, for the caller to open
/// `O_NOFOLLOW` (source) or write via a temp + rename (destination).
fn resolve_parent(root: &Path, path: &Path) -> Result<(OwnedFd, OsString), ContainedCopyError> {
    let rel = path
        .strip_prefix(root)
        .map_err(|_| ContainedCopyError::escape(root, path, "not beneath the root"))?;
    let mut names: Vec<&OsStr> = Vec::new();
    for component in rel.components() {
        match component {
            Component::Normal(name) => names.push(name),
            other => {
                return Err(ContainedCopyError::escape(
                    root,
                    path,
                    format!("non-normal path component {other:?}"),
                ));
            }
        }
    }
    let Some((last, dirs)) = names.split_last() else {
        return Err(ContainedCopyError::escape(
            root,
            path,
            "path must name a file beneath the root, not the root itself",
        ));
    };

    let dir_flags = OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC;
    // A trailing separator or `.` makes the OS follow a symlink at the root's
    // last name whatever the flags ask; the root's components have neither.
    let root_dir: PathBuf = root.components().collect();
    let mut dir = open(root_dir.as_path(), dir_flags, Mode::empty())
        .map_err(|errno| ContainedCopyError::io("open", root, errno.into()))?;
    let mut walked = root.to_path_buf();
    for name in dirs {
        walked.push(name);
        dir = openat(&dir, *name, dir_flags, Mode::empty())
            .map_err(|errno| walk_error(root, path, &walked, &dir, name, errno))?;
    }
    Ok((dir, last.to_os_string()))
}

/// Classify a failed `O_NOFOLLOW` open. A symlink surfaces as `ELOOP` (Linux)
/// or, for `O_DIRECTORY` opens on macOS, as `ENOTDIR` — so besides the errno,
/// ask `AT_SYMLINK_NOFOLLOW` stat whether the failing component is a symlink.
/// The classification only labels the error (escape vs I/O); the open itself
/// already refused to follow the link either way.
fn walk_error(
    root: &Path,
    path: &Path,
    at: &Path,
    dir: &OwnedFd,
    name: &OsStr,
    errno: nix::errno::Errno,
) -> ContainedCopyError {
    use nix::errno::Errno;
    use nix::sys::stat::SFlag;
    let is_symlink = matches!(errno, Errno::ELOOP | Errno::EMLINK)
        || nix::sys::stat::fstatat(dir, name, nix::fcntl::AtFlags::AT_SYMLINK_NOFOLLOW).is_ok_and(
            |st| SFlag::from_bits_truncate(st.st_mode) & SFlag::S_IFMT == SFlag::S_IFLNK,
        );
    if is_symlink {
        ContainedCopyError::escape(
            root,
            path,
            format!("symlink component rejected at {}", at.display()),
        )
    } else {
        ContainedCopyError::io("open", at, errno.into())
    }
}

/// Rename between names relative to pinned directory descriptors.
fn renameat(old_dir: &File, old_name: &OsStr, new_dir: &File, new_name: &OsStr) -> io::Result<()> {
    nix::fcntl::renameat(old_dir, old_name, new_dir, new_name).map_err(Into::into)
}

fn unlinkat(dir: &File, name: &OsStr) -> io::Result<()> {
    nix::unistd::unlinkat(dir, name, nix::unistd::UnlinkatFlags::NoRemoveDir).map_err(Into::into)
}

/// Copy `len` bytes between two pinned descriptors: whole-file reflink where
/// the filesystem supports it, hole-preserving byte copy otherwise. The
/// destination is a freshly created empty temp file.
fn copy_on_descriptors(src: &File, dst: &File, len: u64) -> io::Result<()> {
    pplx_space_reflink::copy_on_descriptors(src, dst, len).map(|_| ())
}

#[cfg(test)]
mod tests;
