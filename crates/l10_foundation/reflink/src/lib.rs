//! Reflink copies that preserve btrfs NoCoW and holes, with a sparse byte-copy
//! fallback. NoCoW is inherited from the source; this is not a policy for
//! converting populated or published images.

#![cfg(unix)]

use std::fs::File;
use std::io;
use std::os::unix::fs::FileExt;
use std::path::Path;

use pplx_space_sparse_file::{Extent, next_extent};

/// Name prefix of the temporary file a copy writes beside its destination
/// before atomically renaming it into place. A process killed mid-copy leaves
/// a file with this prefix; directory owners use it to recognize one.
pub const TEMPORARY_PREFIX: &str = ".reflink-";

/// Reject a filesystem that cannot honor an explicit NoCoW request. Callers
/// may pass a directory descriptor to validate their cache before accepting work.
pub fn validate_nocow_filesystem(file: &File) -> io::Result<()> {
    #[cfg(target_os = "linux")]
    if rustix::fs::fstatfs(file)?.f_type == libc::BTRFS_SUPER_MAGIC {
        return Ok(());
    }
    #[cfg(not(target_os = "linux"))]
    let _ = file;
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "nocow backing requires Linux btrfs",
    ))
}

/// Set and verify NoCoW before populating a btrfs inode. Never use this to
/// convert populated files: their data checksum policy cannot change in place.
pub fn set_nocow_on_empty(file: &File) -> io::Result<()> {
    validate_nocow_filesystem(file)?;
    if file.metadata()?.len() != 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "NoCoW destination must be empty",
        ));
    }
    #[cfg(target_os = "linux")]
    {
        use rustix::fs::{IFlags, ioctl_getflags, ioctl_setflags};

        let flags = ioctl_getflags(file)?;
        // Btrfs requires clearing both compression flags in a separate ioctl.
        // FS_NOCOMP_FL is not named by rustix.
        let compatible = flags & !(IFlags::COMPRESSED | IFlags::from_bits_retain(0x400));
        if compatible != flags {
            ioctl_setflags(file, compatible)?;
        }
        ioctl_setflags(file, compatible | IFlags::NOCOW)?;
        if !ioctl_getflags(file)?.contains(IFlags::NOCOW) {
            return Err(io::Error::other("btrfs did not retain the nocow flag"));
        }
    }
    Ok(())
}

/// Match a NoCoW source on an empty btrfs destination before attempting a
/// reflink. Other source/filesystem combinations retain existing behavior.
/// Attribute failures are errors, never permission to fall back into CoW.
pub fn preserve_nocow(source: &File, destination: &File) -> io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        use rustix::fs::{IFlags, fstatfs, ioctl_getflags};

        if fstatfs(source)?.f_type != libc::BTRFS_SUPER_MAGIC
            || fstatfs(destination)?.f_type != libc::BTRFS_SUPER_MAGIC
            || !ioctl_getflags(source)?.contains(IFlags::NOCOW)
        {
            return Ok(());
        }
        set_nocow_on_empty(destination)?;
    }
    #[cfg(not(target_os = "linux"))]
    let _ = (source, destination);
    Ok(())
}

/// Atomically publish a reflink or sparse byte copy in a caller-owned directory.
/// Returns true for a reflink. A failed copy leaves the previous output intact.
/// Blocking: use a blocking-I/O executor from async code. Privileged callers
/// with untrusted parents must pin them and use [`copy_on_descriptors`] instead.
pub fn copy_file(source: &Path, destination: &Path) -> io::Result<bool> {
    copy_path(source, destination, false)
}

/// Atomically publish only a real reflink. Unsupported cloning is an error;
/// no byte-copy fallback is allowed on latency-sensitive paths.
pub fn reflink_file(source: &Path, destination: &Path) -> io::Result<()> {
    copy_path(source, destination, true).map(|_| ())
}

fn copy_path(source: &Path, destination: &Path, require_reflink: bool) -> io::Result<bool> {
    use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};

    let source = File::options()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(source)?;
    let source_metadata = source.metadata()?;
    if !source_metadata.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "copy source must be regular",
        ));
    }
    let existing = match std::fs::symlink_metadata(destination) {
        Ok(metadata) => {
            if !metadata.is_file()
                || (source_metadata.dev() == metadata.dev()
                    && source_metadata.ino() == metadata.ino())
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "copy destination must be a distinct regular file",
                ));
            }
            Some(metadata.permissions())
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => None,
        Err(error) => return Err(error),
    };
    let parent = destination
        .parent()
        .filter(|path| !path.is_empty())
        .unwrap_or_else(|| Path::new("."));
    // Creation applies the umask. Keeping this descriptor open also permits
    // cloning a read-only source without reopening a read-only destination.
    let temporary = tempfile::Builder::new()
        .prefix(TEMPORARY_PREFIX)
        .permissions(std::fs::Permissions::from_mode(
            source_metadata.mode() & 0o777,
        ))
        .tempfile_in(parent)?;
    let cloned = copy_contents(
        &source,
        temporary.as_file(),
        source_metadata.len(),
        require_reflink,
    )?;
    if let Some(permissions) = existing {
        temporary.as_file().set_permissions(permissions)?;
    }
    temporary
        .persist(destination)
        .map_err(|error| error.error)?;
    Ok(cloned)
}

/// Copy pinned regular files into an empty destination, preserving NoCoW and
/// holes. Returns true when the kernel cloned extents instead of copying bytes.
pub fn copy_on_descriptors(source: &File, destination: &File, len: u64) -> io::Result<bool> {
    copy_contents(source, destination, len, false)
}

fn copy_contents(
    source: &File,
    destination: &File,
    len: u64,
    require_reflink: bool,
) -> io::Result<bool> {
    preserve_nocow(source, destination)?;
    #[cfg(target_os = "linux")]
    match rustix::fs::ioctl_ficlone(destination, source) {
        Ok(()) => return Ok(true),
        Err(error) if require_reflink => return Err(error.into()),
        Err(_) => {}
    }
    #[cfg(not(target_os = "linux"))]
    if require_reflink {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "reflink-only copy requires Linux",
        ));
    }
    sparse_copy(source, destination, len)?;
    Ok(false)
}

/// Byte copy that reproduces the source's holes via `SEEK_DATA`/`SEEK_HOLE`,
/// so a mostly-hole sparse backing file stays sparse on the destination. On
/// a filesystem without data/hole seeking the whole range is treated as one
/// data segment.
fn sparse_copy(src: &File, dst: &File, len: u64) -> io::Result<()> {
    // Trailing holes (and the final size) come from the truncate, not writes.
    dst.set_len(len)?;
    let mut buf = vec![0u8; 1024 * 1024];
    let mut offset: u64 = 0;
    while offset < len {
        match next_extent(src, offset, len)? {
            Extent::Hole(end) => offset = end,
            Extent::Data(end) => {
                copy_segment(src, dst, offset, end, &mut buf)?;
                offset = end;
            }
            Extent::Unsupported => {
                copy_segment(src, dst, offset, len, &mut buf)?;
                break;
            }
        }
    }
    Ok(())
}

fn copy_segment(src: &File, dst: &File, start: u64, end: u64, buf: &mut [u8]) -> io::Result<()> {
    let mut offset = start;
    while offset < end {
        let want = usize::try_from((end - offset).min(buf.len() as u64))
            .map_err(|_| io::Error::other("segment length exceeds usize"))?;
        let chunk = buf
            .get_mut(..want)
            .ok_or_else(|| io::Error::other("copy chunk exceeds buffer"))?;
        let got = src.read_at(chunk, offset)?;
        if got == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "source shrank during copy",
            ));
        }
        let filled = chunk
            .get(..got)
            .ok_or_else(|| io::Error::other("read returned more than requested"))?;
        dst.write_all_at(filled, offset)?;
        offset += got as u64;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
