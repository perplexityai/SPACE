//! Symlink-rejecting, descriptor-relative, atomic file staging beneath a
//! sandbox root.
//!
//! The BYOK delegation RPCs let the unprivileged sandbox-manager hand
//! node-manager (root) paths to copy — restore sources staged by the snapshot
//! pull, the suspend publication staging dir. The RPC layer's lexical
//! containment check cannot stop a compromised caller from planting a symlink,
//! hard link, or FIFO *below* the sandbox dir (it can write the sandbox cache
//! dir and rename entries such as `instance/`), turning a root-privileged copy
//! into an arbitrary host read, an arbitrary host write, or an indefinite
//! blocking open.
//!
//! [`stage_file_contained`] closes those holes:
//!
//! - **Parents resolved descriptor-relative, symlinks rejected.** Both
//!   endpoints' parent directories are walked component-by-component from a
//!   descriptor on the sandbox root, every step opened with `O_NOFOLLOW` (the
//!   userspace equivalent of `openat2`'s `RESOLVE_BENEATH | RESOLVE_NO_SYMLINKS`,
//!   portable to the macOS dev build). A swapped `instance/` (or any) directory
//!   entry that became a symlink is refused.
//! - **Source pinned and checked.** The source is opened `O_NOFOLLOW`
//!   (rejects a symlinked final component) with `O_NONBLOCK` (a planted FIFO
//!   fails the regular-file check instead of blocking root's open forever),
//!   must be a regular file, and must not have multiple hard links (a hard
//!   link to a host file outside the sandbox is refused). A pinned, unlinked
//!   inode is safe: no remaining directory entry aliases it.
//! - **Destination written atomically, never opened by its caller-named
//!   path.** The copy lands in a freshly `O_CREAT | O_EXCL` temp file created
//!   in the resolved destination directory and is `renameat`-swapped into
//!   place. So an interrupted copy never leaves a partial file at the
//!   canonical path (a poisoned backing a later restore would open), a FIFO or
//!   symlink sitting at the destination name cannot wedge or redirect the
//!   write (that name is never opened for writing; rename replaces it), and a
//!   `src == dst` request degrades to a content-preserving rewrite instead of
//!   the truncate-before-read that would destroy the source.
//!
//! Data moves via `FICLONE` (instant, sparse-preserving reflink on btrfs) with
//! a hole-preserving `SEEK_DATA`/`SEEK_HOLE` byte copy as the non-CoW-filesystem
//! fallback — the backing files are sparse LUKS2 containers, so a hole-blind
//! copy would materialize gigabytes of zeros.
//!
//! # Restore staging
//!
//! The `*_for_restore` variants lay a restore source over an instance's
//! large CoW backing, where the per-extent filesystem work is the cost. On
//! btrfs, `FICLONE`, the fsync after it and the eviction of the replaced
//! inode each scale with the file's extent count. These variants differ in
//! two ways, and keep every containment check above:
//!
//! - **The replaced inode is trashed, not evicted.** The copy is swapped
//!   into place with `RENAME_EXCHANGE`, which leaves the replaced inode at
//!   the temp name, and that is renamed into the directory's private
//!   [`crate::stage_trash::TRASH_DIR`]. Both are O(1) directory updates in
//!   one directory tree, and the exchange is a single atomic step: a crash
//!   leaves the old file or the new one at the name, never neither. The
//!   background reaper deletes trashed files later, one at a time. Where
//!   `RENAME_EXCHANGE` or the trash is unavailable, staging falls back to
//!   the plain rename, paying the eviction inline.
//! - **A reflinked copy is not fsynced.** A reflink only adds metadata that
//!   points at the source's extents, which the reflink itself flushes first.
//!   The clone and the exchange that publishes it are then ordered in the
//!   filesystem's transactions, so a crash before they commit leaves the
//!   old file at the name and the source intact, and a retry stages again.
//!   A byte copy writes new data, so it's still fsynced before the exchange.
//!
//! The source is copied, never consumed: a restore source is the sandbox's
//! suspend checkpoint, which outlives the restore. Its retries and later
//! starts stage it again, and its uploads and forks read it.

use std::ffi::{OsStr, OsString};
use std::fs::File;
use std::io;
use std::os::fd::OwnedFd;
use std::os::unix::fs::MetadataExt;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use nix::fcntl::{OFlag, open, openat};
use nix::sys::stat::Mode;

/// Per-process counter making staging temp file names unique.
static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Wall time of each phase of one staging copy, for callers that report
/// where a slow stage spent its time. A phase is `Some` once it has run,
/// whether or not it succeeded; `succeeded` is set only when the staged file
/// is in place.
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct StageTimings {
    /// `FICLONE` or byte copy into the temp file.
    pub(crate) copy: Option<Duration>,
    /// Whether the copy was a reflink rather than a byte copy.
    pub(crate) reflinked: bool,
    /// `fsync` of the temp file.
    pub(crate) fsync: Option<Duration>,
    /// Putting the temp file at the destination name: a `RENAME_EXCHANGE`
    /// with the replaced file on restore staging, otherwise a `renameat`
    /// over it. Either way the replaced inode is still referenced, so this
    /// is the directory update alone.
    pub(crate) rename: Option<Duration>,
    /// Renaming the exchanged-out inode into the staging trash, where the
    /// background reaper deletes it. `None` when nothing was exchanged.
    pub(crate) trash: Option<Duration>,
    /// Dropping the last reference to the replaced inode inline, where the
    /// kernel evicts it and frees its extents: when the rename replaced it
    /// directly, or the trash refused it. `None` when there was nothing to
    /// replace, or it went to the trash.
    pub(crate) old_inode_release: Option<Duration>,
    /// Extent count of the source, from `FIEMAP` (`None` if unavailable).
    pub(crate) source_extents: Option<u32>,
    /// Extent count of the replaced destination inode.
    pub(crate) replaced_extents: Option<u32>,
    pub(crate) succeeded: bool,
}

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
/// further reduced by the umask), matching what the previous `cp` produced.
/// Return the copied inode's descriptor for caller-owned publication permissions.
/// Blocking — call from `spawn_blocking`.
pub fn stage_file_contained(
    root: &Path,
    src: &Path,
    dst: &Path,
) -> Result<File, ContainedCopyError> {
    stage_contained(root, src, dst, false, None)
}

/// [`stage_file_contained`] for restore staging (see "Restore staging" in the
/// module docs), reporting each phase's wall time into `timings` (filled in
/// on failure too) under per-phase tracing spans.
pub(crate) fn stage_file_contained_for_restore(
    root: &Path,
    src: &Path,
    dst: &Path,
    timings: &mut StageTimings,
) -> Result<File, ContainedCopyError> {
    stage_contained(root, src, dst, false, Some(timings))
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
    stage_contained(root, src, dst, true, None)
}

/// [`stage_disk_file_contained`] for restore staging (see "Restore staging"
/// in the module docs), reporting each phase's wall time into `timings`
/// (filled in on failure too) under per-phase tracing spans.
pub(crate) fn stage_disk_file_contained_for_restore(
    root: &Path,
    src: &Path,
    dst: &Path,
    timings: &mut StageTimings,
) -> Result<File, ContainedCopyError> {
    stage_contained(root, src, dst, true, Some(timings))
}

fn stage_contained(
    root: &Path,
    src: &Path,
    dst: &Path,
    refuse_empty: bool,
    timings: Option<&mut StageTimings>,
) -> Result<File, ContainedCopyError> {
    // Source: pin the parent, then open the final component O_NOFOLLOW so a
    // symlinked source file is refused. O_NONBLOCK so a planted FIFO fails the
    // regular-file check below instead of blocking the open forever.
    let (src_dir, src_name) = resolve_parent(root, src)?;
    let src_fd = openat(
        &src_dir,
        src_name.as_os_str(),
        OFlag::O_RDONLY | OFlag::O_NOFOLLOW | OFlag::O_NONBLOCK | OFlag::O_CLOEXEC,
        Mode::empty(),
    )
    .map_err(|errno| walk_error(root, src, src, &src_dir, &src_name, errno))?;
    let src_file = File::from(src_fd);
    let src_meta = src_file
        .metadata()
        .map_err(|e| ContainedCopyError::io("stat", src, e))?;
    if !src_meta.is_file() {
        return Err(ContainedCopyError::escape(
            root,
            src,
            "source is not a regular file",
        ));
    }
    // A hard link the caller planted inside the sandbox can point at an inode
    // whose other name lives outside — the symlink walk can't see that, so
    // refuse any multiply-linked source. Sealed LUKS artifacts are single-link.
    if src_meta.nlink() > 1 {
        return Err(ContainedCopyError::escape(
            root,
            src,
            format!("source has {} hard links; refusing", src_meta.nlink()),
        ));
    }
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
    let dst_dir = File::from(dst_dir);
    match timings {
        Some(timings) => stage_open_file_timed(&src_file, &dst_dir, &dst_name, timings, true),
        None => stage_open_file(&src_file, &dst_dir, &dst_name),
    }
    .map_err(|error| ContainedCopyError::io("stage", dst, error))
}

/// Stage from a pinned source into a pinned destination directory. The final
/// name is replaced, never opened for writing; retries therefore cannot
/// truncate an existing output or follow a destination link. Return the copied
/// inode's descriptor so subsequent ownership changes cannot race a lookup.
pub(crate) fn stage_open_file(
    src_file: &File,
    dst_dir: &File,
    dst_name: &OsStr,
) -> io::Result<File> {
    stage_open_file_timed(
        src_file,
        dst_dir,
        dst_name,
        &mut StageTimings::default(),
        false,
    )
}

/// [`stage_open_file`], timing each phase into `timings`. With `restore`,
/// it stages as described under "Restore staging" in the module docs, and
/// each phase also runs under a `contained_copy.<phase>` span nested in the
/// caller's current span; other callers run on blocking threads with no
/// current span, where these would become stray root spans.
fn stage_open_file_timed(
    src_file: &File,
    dst_dir: &File,
    dst_name: &OsStr,
    timings: &mut StageTimings,
    restore: bool,
) -> io::Result<File> {
    let mut components = Path::new(dst_name).components();
    if !matches!(components.next(), Some(Component::Normal(_))) || components.next().is_some() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "expected one destination file name",
        ));
    }
    let src_meta = src_file.metadata()?;
    // The pinned source may have been unlinked (e.g. restore memory held by a
    // jail bind). Reject aliases, not an inode with no remaining names.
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
    if restore {
        timings.source_extents = extent_count(src_file);
    }

    // Copy → fsync → atomic rename; on any failure remove the temp so a
    // partial never survives. Each phase is timed separately: on a large
    // backing the fsync (extent and log-tree commit) can dwarf the reflink.
    let staged = (|| -> io::Result<bool> {
        timings.reflinked = phase(restore, "contained_copy.copy", &mut timings.copy, || {
            pplx_space_file_io::reflink::copy_on_descriptors(src_file, &tmp_file, src_meta.len())
        })?;
        // A reflinked restore copy is not fsynced: see "Restore staging" in
        // the module docs. A byte copy still is.
        if !(restore && timings.reflinked) {
            phase(restore, "contained_copy.fsync", &mut timings.fsync, || {
                tmp_file.sync_all()
            })?;
        }
        // Restore staging swaps the copy into place and keeps the replaced
        // inode under the temp name, for the trash below.
        let replaced = if restore {
            open_replaced(dst_dir, dst_name)
        } else {
            None
        };
        timings.replaced_extents = replaced.as_ref().and_then(extent_count);
        if replaced.is_some() {
            match phase(
                restore,
                "contained_copy.rename",
                &mut timings.rename,
                || exchange(dst_dir, &tmp_name, dst_name),
            ) {
                Ok(()) => return Ok(true),
                // No RENAME_EXCHANGE here: rename over the name, as below.
                Err(error) if exchange_unsupported(&error) => {}
                Err(error) => return Err(error),
            }
        }
        phase(
            restore,
            "contained_copy.rename",
            &mut timings.rename,
            || renameat(dst_dir, &tmp_name, dst_dir, dst_name),
        )?;
        // On the fallback, `replaced` pins the old inode across the rename,
        // so its eviction is timed on its own here instead of inside it.
        if let Some(replaced) = replaced {
            phase(
                restore,
                "contained_copy.old_inode_release",
                &mut timings.old_inode_release,
                || {
                    drop(replaced);
                    Ok(())
                },
            )?;
        }
        Ok(false)
    })();
    timings.succeeded = staged.is_ok();
    match staged {
        Ok(true) => {
            // `tmp_name` now names the replaced inode. Move it to the trash
            // for the background reaper; if that's refused, delete it here,
            // paying its eviction inline as before.
            let trashed = phase(restore, "contained_copy.trash", &mut timings.trash, || {
                trash_replaced(dst_dir, &tmp_name, dst_name)
            });
            match trashed {
                Ok(()) => crate::stage_trash::wake(),
                Err(error) => {
                    tracing::warn!(%error, "could not move the replaced backing to the staging trash; deleting it inline");
                    let removed = phase(
                        restore,
                        "contained_copy.old_inode_release",
                        &mut timings.old_inode_release,
                        || unlinkat(dst_dir, &tmp_name),
                    );
                    if let Err(cleanup_error) = removed {
                        tracing::warn!(%cleanup_error, temp = ?tmp_name, "failed to remove the replaced backing");
                    }
                }
            }
        }
        Ok(false) => {}
        Err(error) => {
            if let Err(cleanup_error) = unlinkat(dst_dir, &tmp_name) {
                tracing::warn!(%cleanup_error, temp = ?tmp_name, "failed to remove incomplete staging file");
            }
            return Err(error);
        }
    }
    Ok(tmp_file)
}

/// Atomically swap the names `a` and `b` in `dir` (`RENAME_EXCHANGE`).
fn exchange(dir: &File, a: &OsStr, b: &OsStr) -> io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        nix::fcntl::renameat2(dir, a, dir, b, nix::fcntl::RenameFlags::RENAME_EXCHANGE)
            .map_err(Into::into)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (dir, a, b);
        Err(io::Error::from(io::ErrorKind::Unsupported))
    }
}

/// Whether `exchange` failed because the filesystem or kernel can't do it,
/// rather than because of the names.
fn exchange_unsupported(error: &io::Error) -> bool {
    error.kind() == io::ErrorKind::Unsupported
        || matches!(
            error.raw_os_error(),
            Some(libc::EINVAL | libc::ENOSYS | libc::EOPNOTSUPP)
        )
}

/// Move the replaced inode, now at `tmp_name`, into `dir`'s staging trash
/// under a unique name derived from the name it replaced.
fn trash_replaced(dir: &File, tmp_name: &OsStr, dst_name: &OsStr) -> io::Result<()> {
    let trash = crate::stage_trash::open_trash_dir(dir)?;
    let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let mut name = dst_name.to_os_string();
    name.push(format!(".replaced.{}.{seq}", std::process::id()));
    renameat(dir, tmp_name, &trash, &name)
}

/// Pin the regular file currently named `name` in `dir`, if any, so the
/// caller controls when its last reference drops. The name is opened
/// `O_PATH | O_NOFOLLOW` (no open side effects, symlinks not followed), and
/// only a verified regular file is re-opened read-only through that same
/// descriptor. Best-effort: any failure means "nothing pinned", which only
/// folds the eviction back into the rename's time.
fn open_replaced(dir: &File, name: &OsStr) -> Option<File> {
    #[cfg(target_os = "linux")]
    {
        use std::os::fd::AsRawFd;
        let path_fd = openat(
            dir,
            name,
            OFlag::O_PATH | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC,
            Mode::empty(),
        )
        .ok()?;
        let stat = nix::sys::stat::fstat(&path_fd).ok()?;
        if nix::sys::stat::SFlag::from_bits_truncate(stat.st_mode) & nix::sys::stat::SFlag::S_IFMT
            != nix::sys::stat::SFlag::S_IFREG
        {
            return None;
        }
        // Re-open the pinned inode itself, never the (caller-writable) name.
        let reopened = open(
            format!("/proc/self/fd/{}", path_fd.as_raw_fd()).as_str(),
            OFlag::O_RDONLY | OFlag::O_NONBLOCK | OFlag::O_CLOEXEC,
            Mode::empty(),
        )
        .ok()?;
        Some(File::from(reopened))
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (dir, name);
        None
    }
}

/// The number of extents mapping `file`, via `FIEMAP` with an empty extent
/// buffer: the kernel walks the extent tree and reports only the count. No
/// `FIEMAP_FLAG_SYNC`, so it never forces writeback. `None` where `FIEMAP` is
/// unsupported.
pub(crate) fn extent_count(file: &File) -> Option<u32> {
    #[cfg(target_os = "linux")]
    {
        use std::os::fd::AsRawFd;
        #[repr(C)]
        #[derive(Default)]
        struct Fiemap {
            start: u64,
            length: u64,
            flags: u32,
            mapped_extents: u32,
            extent_count: u32,
            reserved: u32,
        }
        const _: () = assert!(std::mem::size_of::<Fiemap>() == 32);
        // _IOWR('f', 11, struct fiemap)
        const FS_IOC_FIEMAP: libc::c_ulong = 0xC020_660B;
        let mut map = Fiemap {
            length: u64::MAX,
            ..Fiemap::default()
        };
        // SAFETY: `map` is a live `struct fiemap` with `fm_extent_count = 0`,
        // so the kernel writes only the header, never past it.
        let rc = unsafe { libc::ioctl(file.as_raw_fd(), FS_IOC_FIEMAP as _, &mut map) };
        (rc == 0).then_some(map.mapped_extents)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = file;
        None
    }
}

/// Run one staging phase, storing its wall time in `elapsed` whatever the
/// result.
fn phase<T>(
    spans: bool,
    name: &'static str,
    elapsed: &mut Option<Duration>,
    work: impl FnOnce() -> io::Result<T>,
) -> io::Result<T> {
    let span = if spans {
        tracing::info_span!("contained_copy.phase", otel.name = name)
    } else {
        tracing::Span::none()
    };
    let started = Instant::now();
    let result = span.in_scope(work);
    *elapsed = Some(started.elapsed());
    result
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
/// node-derived segments like `instance/`, whose directory *entry* the caller
/// can rename — are rejected. Symlinks *above* `root` (e.g. the `/space` bind
/// on dev hosts) are fine: `root` itself is service-derived, not caller input.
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
    let mut dir = open(root, dir_flags, Mode::empty())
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
pub(crate) fn copy_on_descriptors(src: &File, dst: &File, len: u64) -> io::Result<()> {
    pplx_space_file_io::reflink::copy_on_descriptors(src, dst, len).map(|_| ())
}

#[cfg(test)]
mod tests;
