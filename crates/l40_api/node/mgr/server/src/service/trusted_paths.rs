//! Pin privileged inputs before mutating or mounting them. Path validation alone
//! does not protect a subsequent pathname lookup from replacement.
use std::fs::File;
use std::io;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd};
use std::os::unix::fs::{FileTypeExt, MetadataExt};
use std::path::{Component, Path, PathBuf};

use nix::fcntl::{OFlag, open, openat};
use nix::sys::stat::{Mode, fchmod};
use nix::unistd::{Gid, Uid, fchown};
use pplx_space_sandbox_model::SandboxId;
use tonic::Status;

const DIRECTORY: OFlag = OFlag::O_RDONLY
    .union(OFlag::O_DIRECTORY)
    .union(OFlag::O_NOFOLLOW)
    .union(OFlag::O_CLOEXEC);

/// Pins a directory without opening it. `O_PATH` skips the filesystem's open
/// hook. btrfs's takes the directory's inode lock exclusively, so opening the
/// shared sandbox cache directory queues behind every entry creation or removal
/// in it, each of which can hold that lock while it waits for a transaction
/// commit: seconds on a busy node.
#[cfg(target_os = "linux")]
const ANCHOR: OFlag = OFlag::O_PATH
    .union(OFlag::O_DIRECTORY)
    .union(OFlag::O_NOFOLLOW)
    .union(OFlag::O_CLOEXEC);
// Without O_PATH an anchor is an ordinary directory descriptor.
#[cfg(not(target_os = "linux"))]
const ANCHOR: OFlag = DIRECTORY;

/// A directory pinned only as the `dirfd` of `*at` calls beneath it. On Linux
/// it is resolved but never opened, so it cannot be listed, synced, re-owned
/// or passed to an ioctl; [`open_directory`] pins a directory for those.
#[derive(Debug)]
pub(crate) struct DirectoryAnchor(File);

impl AsFd for DirectoryAnchor {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.0.as_fd()
    }
}

/// How a walk pins its last component. Every descriptor before that one only
/// anchors the next lookup.
#[derive(Clone, Copy, Debug)]
enum Pin {
    Open,
    Anchor,
}

impl Pin {
    /// The flags pinning a component that is last unless `more` follow it.
    fn flags(self, more: bool) -> OFlag {
        match (self, more) {
            (Self::Open, false) => DIRECTORY,
            (Self::Open, true) | (Self::Anchor, _) => ANCHOR,
        }
    }
}

fn path_error(error: impl std::fmt::Display) -> Status {
    Status::failed_precondition(format!("unsafe or unavailable privileged path: {error}"))
}

fn require_path(actual: &str, expected: PathBuf) -> Result<(), Status> {
    // Compare the spelling too: Path equality normalizes some degenerate forms.
    if actual != expected.to_string_lossy() {
        return Err(Status::invalid_argument(
            "path does not belong to this sandbox",
        ));
    }
    Ok(())
}

pub(crate) fn canonical_sandbox_id(raw: &str) -> Result<SandboxId, Status> {
    let id: SandboxId = raw.parse().map_err(path_error)?;
    if raw != id.to_string() {
        return Err(Status::invalid_argument(
            "sandbox_id must use canonical UUID spelling",
        ));
    }
    Ok(id)
}

pub(super) fn validate_rootfs_device(id: &str, path: &str) -> Result<(), Status> {
    let id = canonical_sandbox_id(id)?;
    require_path(path, format!("/dev/mapper/sbxroot-{id}").into())
}

pub(super) fn validate_snapshot_volume(id: &str, path: &str) -> Result<(), Status> {
    let id = canonical_sandbox_id(id)?;
    require_path(
        path,
        Path::new(super::CACHE_DIR)
            .join(id.to_string())
            .join("snapshot-vol"),
    )
}

/// A refusal from this module for filesystem code that reports `io::Error`:
/// a `NotFound` status stays `NotFound`; any other status, including an
/// absent or unsafe installation root, becomes `PermissionDenied`. The status
/// is kept as the source.
pub(crate) fn io_error(error: Status) -> io::Error {
    io::Error::new(
        if error.code() == tonic::Code::NotFound {
            io::ErrorKind::NotFound
        } else {
            io::ErrorKind::PermissionDenied
        },
        error,
    )
}

pub(crate) fn open_directory(path: &Path) -> Result<File, Status> {
    pin_directory(path, Pin::Open)
}

/// Pins `path` as [`open_directory`] does, for callers that only look up,
/// create or remove names beneath it.
pub(crate) fn resolve_directory(path: &Path) -> Result<DirectoryAnchor, Status> {
    pin_directory(path, Pin::Anchor).map(DirectoryAnchor)
}

fn pin_directory(path: &Path, pin: Pin) -> Result<File, Status> {
    if !path.is_absolute() {
        return Err(Status::invalid_argument(
            "privileged directory must be absolute",
        ));
    }
    if let Ok(relative) = path.strip_prefix("/space") {
        return open_beneath_installation(Path::new("/space"), relative, 0, pin);
    }
    let relative = path.strip_prefix("/").map_err(path_error)?;
    let flags = pin.flags(relative.components().next().is_some());
    walk_directory(
        File::from(open(Path::new("/"), flags, Mode::empty()).map_err(path_error)?),
        relative,
        pin,
    )
}

fn open_beneath_installation(
    root: &Path,
    relative: &Path,
    owner: u32,
    pin: Pin,
) -> Result<File, Status> {
    // /space is installed by the host administrator. Devboxes deliberately
    // point it into the administrator's persistent directory. Trust that fixed
    // root-owned entry, not caller-supplied symlinks beneath it. Cache children
    // are intentionally group-writable and are walked with O_NOFOLLOW.
    let entry = std::fs::symlink_metadata(root).map_err(path_error)?;
    if entry.uid() != owner || (!entry.is_symlink() && entry.mode() & 0o022 != 0) {
        return Err(path_error("installation root is not administrator-owned"));
    }
    let flags = pin.flags(relative.components().next().is_some()) & !OFlag::O_NOFOLLOW;
    let directory = File::from(open(root, flags, Mode::empty()).map_err(path_error)?);
    let metadata = directory.metadata().map_err(path_error)?;
    if metadata.uid() != owner || metadata.mode() & 0o022 != 0 {
        return Err(path_error(
            "installation root is writable by group or others",
        ));
    }
    walk_directory(directory, relative, pin)
}

fn walk_directory(mut directory: File, relative: &Path, pin: Pin) -> Result<File, Status> {
    let mut components = relative.components().peekable();
    while let Some(component) = components.next() {
        match component {
            Component::Normal(name) => {
                let flags = pin.flags(components.peek().is_some());
                directory = File::from(
                    openat(&directory, Path::new(name), flags, Mode::empty()).map_err(|error| {
                        if error == nix::errno::Errno::ENOENT {
                            Status::not_found("privileged directory component is absent")
                        } else {
                            path_error(error)
                        }
                    })?,
                );
            }
            _ => {
                return Err(Status::invalid_argument(
                    "invalid privileged path component",
                ));
            }
        }
    }
    Ok(directory)
}

pub(crate) fn create_directory(path: &Path) -> Result<File, Status> {
    create_pinned_directory(path, Pin::Open)
}

fn create_pinned_directory(path: &Path, pin: Pin) -> Result<File, Status> {
    if path == Path::new("/") || path == Path::new("/space") {
        return pin_directory(path, pin);
    }
    let parent = create_pinned_directory(
        path.parent().ok_or_else(|| path_error("missing parent"))?,
        Pin::Anchor,
    )?;
    let name = path
        .file_name()
        .ok_or_else(|| path_error("missing directory name"))?;
    match nix::sys::stat::mkdirat(&parent, name, Mode::from_bits_truncate(0o700)) {
        Ok(()) | Err(nix::errno::Errno::EEXIST) => {}
        Err(error) => return Err(path_error(error)),
    }
    openat(&parent, name, pin.flags(false), Mode::empty())
        .map(File::from)
        .map_err(path_error)
}

pub(super) fn permission_inode(path: &Path) -> Result<File, Status> {
    let parent = resolve_directory(path.parent().ok_or_else(|| path_error("missing parent"))?)?;
    let name = path
        .file_name()
        .ok_or_else(|| path_error("missing file name"))?;
    let file = File::from(
        openat(
            &parent,
            name,
            OFlag::O_RDONLY | OFlag::O_NOFOLLOW | OFlag::O_NONBLOCK | OFlag::O_CLOEXEC,
            Mode::empty(),
        )
        .map_err(path_error)?,
    );
    let metadata = file.metadata().map_err(path_error)?;
    if !metadata.is_dir() && (!metadata.is_file() || metadata.nlink() != 1) {
        return Err(path_error(
            "permission target must be a directory or single-link regular file",
        ));
    }
    Ok(file)
}

pub(crate) fn open_regular_file(
    directory: impl AsFd,
    name: &std::ffi::OsStr,
) -> Result<File, Status> {
    open_regular_file_with_flags(directory, name, OFlag::O_RDONLY)
}

pub(super) fn open_bind_target(directory: &File, name: &std::ffi::OsStr) -> Result<File, Status> {
    // Do not truncate on retries. Validate the opened inode before mounting;
    // pathname checks followed by File::create can follow a replacement link.
    open_regular_file_with_flags(directory, name, OFlag::O_RDONLY | OFlag::O_CREAT)
}

pub(super) fn open_bind_directory(
    directory: &File,
    name: &std::ffi::OsStr,
) -> Result<File, Status> {
    // The parent may be writable by the sandbox uid. Create and open the
    // mountpoint relative to the pinned parent so a planted link cannot
    // redirect a root-owned mount outside it.
    require_file_name(name)?;
    match nix::sys::stat::mkdirat(directory, name, Mode::from_bits_truncate(0o700)) {
        Ok(()) | Err(nix::errno::Errno::EEXIST) => {}
        Err(error) => return Err(path_error(error)),
    }
    openat(directory, name, DIRECTORY, Mode::empty())
        .map(File::from)
        .map_err(path_error)
}

fn require_file_name(name: &std::ffi::OsStr) -> Result<(), Status> {
    if Path::new(name).components().count() != 1
        || !matches!(
            Path::new(name).components().next(),
            Some(Component::Normal(_))
        )
    {
        return Err(path_error("expected a file name"));
    }
    Ok(())
}

fn open_regular_file_with_flags(
    directory: impl AsFd,
    name: &std::ffi::OsStr,
    flags: OFlag,
) -> Result<File, Status> {
    require_file_name(name)?;
    let file = File::from(
        openat(
            directory,
            Path::new(name),
            flags | OFlag::O_NOFOLLOW | OFlag::O_NONBLOCK | OFlag::O_CLOEXEC,
            Mode::from_bits_truncate(0o600),
        )
        .map_err(path_error)?,
    );
    let metadata = file.metadata().map_err(path_error)?;
    // A restore-memory bind can retain an inode after its artifact name is
    // retired. Zero links are safe: no other pathname can alias that inode.
    if !metadata.is_file() || metadata.nlink() > 1 {
        return Err(path_error(
            "snapshot input must be regular and not multiply linked",
        ));
    }
    Ok(file)
}

pub(super) fn reown(file: &File, uid: u32) -> Result<(), Status> {
    fchown(file, Some(Uid::from_raw(uid)), Some(Gid::from_raw(uid))).map_err(path_error)
}

pub(super) fn open_rootfs_device(path: &Path) -> Result<File, Status> {
    // /dev/mapper aliases are intentionally symlinks maintained by root/udev.
    // Pin the resolved device; do not re-resolve the alias at mount time.
    #[cfg(target_os = "linux")]
    let flags = OFlag::O_PATH | OFlag::O_CLOEXEC;
    #[cfg(not(target_os = "linux"))]
    let flags = OFlag::O_RDONLY | OFlag::O_NONBLOCK | OFlag::O_CLOEXEC;
    let file = File::from(open(path, flags, Mode::empty()).map_err(path_error)?);
    if !file
        .metadata()
        .map_err(path_error)?
        .file_type()
        .is_block_device()
    {
        return Err(Status::failed_precondition(
            "rootfs source is not a block device",
        ));
    }
    Ok(file)
}

pub(super) fn bind_pinned(source: &File, target: &Path) -> Result<(), Status> {
    super::snapshots::bind_mount_file(
        &PathBuf::from(format!("/proc/self/fd/{}", source.as_raw_fd())),
        target,
    )
}

pub(super) fn bind_pinned_files(source: &File, target: &File) -> Result<(), Status> {
    bind_pinned(
        source,
        &PathBuf::from(format!("/proc/self/fd/{}", target.as_raw_fd())),
    )
}

/// Retain a dedicated shared mount in the host. The contained VMM receives a
/// slave copy, so later encrypted-volume binds propagate inward without giving
/// the VMM any mount authority or propagating its mounts back to the host.
#[cfg(target_os = "linux")]
pub(super) fn shared_state_mount(jail: &File) -> Result<(), Status> {
    use std::os::unix::fs::MetadataExt;
    let original = open_bind_directory(jail, "state".as_ref())?;
    bind_pinned_files(&original, &original)?;
    let mounted = open_bind_directory(jail, "state".as_ref())?;
    let before = original.metadata().map_err(path_error)?;
    let after = mounted.metadata().map_err(path_error)?;
    if (before.dev(), before.ino()) != (after.dev(), after.ino()) {
        return Err(Status::failed_precondition(
            "state mount changed during preparation",
        ));
    }
    nix::mount::mount(
        None::<&str>,
        PathBuf::from(format!("/proc/self/fd/{}", mounted.as_raw_fd())).as_path(),
        None::<&str>,
        nix::mount::MsFlags::MS_SHARED,
        None::<&str>,
    )
    .map_err(path_error)
}

#[cfg(not(target_os = "linux"))]
pub(super) fn shared_state_mount(_jail: &File) -> Result<(), Status> {
    Err(Status::failed_precondition(
        "runtime state mounts require Linux",
    ))
}

pub(super) fn export_permissions(path: &Path, gid: Option<u32>) -> Result<(), Status> {
    let directory = open_directory(path)?;
    export_directory_permissions(&directory, gid)
}

pub(super) fn export_directory_permissions(
    directory: &File,
    gid: Option<u32>,
) -> Result<(), Status> {
    export_directory(directory, gid, 0, &mut 100_000)
}

fn export_directory(
    directory: &File,
    gid: Option<u32>,
    depth: usize,
    remaining: &mut usize,
) -> Result<(), Status> {
    if depth > 64 {
        return Err(Status::resource_exhausted(
            "snapshot export tree is too deep",
        ));
    }
    let mut entries =
        nix::dir::Dir::openat(directory, ".", DIRECTORY, Mode::empty()).map_err(path_error)?;
    for entry in entries.iter() {
        let entry = entry.map_err(path_error)?;
        let name = entry.file_name();
        if matches!(name.to_bytes(), b"." | b"..") {
            continue;
        }
        *remaining = remaining
            .checked_sub(1)
            .ok_or_else(|| Status::resource_exhausted("snapshot export tree is too large"))?;
        let file = File::from(
            openat(
                directory,
                name,
                OFlag::O_RDONLY | OFlag::O_NOFOLLOW | OFlag::O_NONBLOCK | OFlag::O_CLOEXEC,
                Mode::empty(),
            )
            .map_err(path_error)?,
        );
        let metadata = file.metadata().map_err(path_error)?;
        if metadata.is_dir() {
            export_directory(&file, gid, depth + 1, remaining)?;
        } else if metadata.is_file() && metadata.nlink() == 1 {
            set_permissions(&file, gid, 0o660)?;
        } else {
            return Err(Status::failed_precondition(
                "snapshot export contains a special file or hard link",
            ));
        }
    }
    set_permissions(directory, gid, 0o2770)
}

pub(super) fn set_permissions(file: &File, gid: Option<u32>, mode: u32) -> Result<(), Status> {
    if let Some(gid) = gid {
        fchown(file, None, Some(Gid::from_raw(gid))).map_err(path_error)?;
    }
    fchmod(file, Mode::from_bits_truncate(mode as _)).map_err(path_error)
}

#[cfg(test)]
mod tests;
