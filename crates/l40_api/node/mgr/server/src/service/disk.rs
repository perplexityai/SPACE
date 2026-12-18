use super::*;

/// A census that cannot fit must fail, never publish a truncated total/list.
/// The budget is shared by nested walks, including ignored directory entries.
pub(super) struct DirectoryBudget {
    remaining: usize,
    started: Instant,
}

impl Default for DirectoryBudget {
    fn default() -> Self {
        Self {
            remaining: 16_384,
            started: Instant::now(),
        }
    }
}

impl DirectoryBudget {
    pub(super) fn directories(&mut self, path: &Path) -> std::io::Result<Vec<PathBuf>> {
        self.check()?;
        let entries = match std::fs::read_dir(path) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => return Err(error),
        };
        let mut paths = Vec::new();
        for entry in entries {
            self.check()?;
            self.remaining -= 1;
            let entry = entry?;
            // Do not walk symlinked cache roots outside the census tree.
            if entry.file_type()?.is_dir() {
                paths.push(entry.path());
            }
        }
        Ok(paths)
    }

    fn check(&self) -> std::io::Result<()> {
        if self.remaining == 0 || self.started.elapsed() >= Duration::from_secs(2) {
            return Err(std::io::Error::other("directory inventory budget exceeded"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;

pub(super) fn read_pid_from_symlink(path: &str) -> Option<u32> {
    std::fs::read_link(path).ok().and_then(|target| {
        target
            .file_name()
            .and_then(|name| name.to_str())
            .and_then(|s| s.parse::<u32>().ok())
            .filter(|pid| launch::validate_process_pid(*pid).is_ok())
    })
}

/// Extent bytes under one measured path, from each file's own extent items
/// (see [`pplx_space_btrfs::fd::extent_bytes`]).
pub(super) struct BtrfsDiskUsage {
    /// Bytes the path's files wrote after their own origin (the file's or its
    /// subvolume's creation, whichever is later). Bytes inherited from a
    /// reflink or snapshot source are excluded, so summing paths attributes
    /// each shared extent once, to its writer. This is not btrfs exclusivity:
    /// a later snapshot can share these bytes, and bytes inherited from a
    /// since-deleted source stay excluded.
    pub(super) written_bytes: u64,
    /// Every allocated byte the path's files reference, shared or not.
    pub(super) referenced_bytes: u64,
}

// Bounds node-manager's own work between bounded kernel calls; no single call
// can outlive its chunk, so this budget is actually enforced.
pub(super) const DISK_MEASUREMENT_BUDGET: Duration = Duration::from_secs(30);
const MEASUREMENT_MAX_DEPTH: usize = 64;

/// Measures the regular files under `path`, which must be on btrfs, without
/// following symlinks. Each kernel call reads at most one fixed-size chunk of
/// one file's own items, so cost is proportional to the files' extent-item
/// count, never to how many subvolumes share an extent. This replaces
/// `btrfs filesystem du`, whose FIEMAP sharedness walk is one unkillable
/// ioctl whose cost grows with reflink and snapshot fan-out.
///
/// Returns `Ok(None)` when the path is gone by the time it is measured.
pub(super) fn btrfs_extent_usage(
    path: &str,
    budget: Duration,
) -> Result<Option<BtrfsDiskUsage>, String> {
    let deadline = Instant::now() + budget.min(DISK_MEASUREMENT_BUDGET);
    let root = match open_measured(None, Path::new(path).as_os_str()) {
        Ok(root) => root,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(format!("open {path}: {error}")),
    };
    if !crate::btrfs::is_on_btrfs(&root).map_err(|error| format!("statfs {path}: {error}"))? {
        return Err(format!("{path} is not on btrfs"));
    }
    let mut usage = BtrfsDiskUsage {
        written_bytes: 0,
        referenced_bytes: 0,
    };
    let mut linked = std::collections::HashSet::new();
    let measured = measure_inode(&root, deadline, 0, &mut usage, &mut linked);
    // A concurrently deleted target can fail part-way or come back partial.
    match (measured, Path::new(path).try_exists()) {
        (_, Ok(false)) => Ok(None),
        (Ok(()), _) => Ok(Some(usage)),
        (Err(error), Ok(true)) => Err(format!("measure {path}: {error}")),
        (Err(error), Err(exists_error)) => Err(format!(
            "measure {path}: {error}; check path existence: {exists_error}"
        )),
    }
}

fn measure_inode(
    file: &std::fs::File,
    deadline: Instant,
    depth: usize,
    usage: &mut BtrfsDiskUsage,
    linked: &mut std::collections::HashSet<(u64, u64)>,
) -> std::io::Result<()> {
    let metadata = file.metadata()?;
    if metadata.is_file() {
        // Count a multiply linked inode once; btrfs gives each subvolume its
        // own device number, so (dev, ino) is unique.
        if metadata.nlink() > 1 && !linked.insert((metadata.dev(), metadata.ino())) {
            return Ok(());
        }
        let bytes = crate::btrfs::extent_bytes(file, deadline)?;
        usage.written_bytes = usage.written_bytes.saturating_add(bytes.written);
        usage.referenced_bytes = usage.referenced_bytes.saturating_add(bytes.referenced);
        return Ok(());
    }
    if !metadata.is_dir() {
        return Ok(());
    }
    if depth >= MEASUREMENT_MAX_DEPTH {
        return Err(std::io::Error::other("measured tree exceeds depth limit"));
    }
    let mut entries = nix::dir::Dir::openat(
        file,
        ".",
        nix::fcntl::OFlag::O_RDONLY | nix::fcntl::OFlag::O_DIRECTORY | nix::fcntl::OFlag::O_CLOEXEC,
        nix::sys::stat::Mode::empty(),
    )?;
    for entry in entries.iter() {
        if Instant::now() >= deadline {
            return Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "disk measurement budget exceeded",
            ));
        }
        let entry = entry?;
        let name = entry.file_name();
        if matches!(name.to_bytes(), b"." | b"..") {
            continue;
        }
        use nix::dir::Type;
        if !matches!(entry.file_type(), None | Some(Type::File | Type::Directory)) {
            continue;
        }
        use std::os::unix::ffi::OsStrExt;
        let child = match open_measured(Some(file), std::ffi::OsStr::from_bytes(name.to_bytes())) {
            Ok(child) => child,
            // Raced with deletion or replaced by a symlink: not ours to count.
            Err(error)
                if matches!(
                    error.raw_os_error(),
                    Some(libc::ENOENT | libc::ELOOP | libc::ENXIO)
                ) =>
            {
                continue;
            }
            Err(error) => return Err(error),
        };
        measure_inode(&child, deadline, depth + 1, usage, linked)?;
    }
    Ok(())
}

/// Opens without following a final symlink or blocking on a FIFO, readable so
/// btrfs accepts the descriptor for tree search.
fn open_measured(
    parent: Option<&std::fs::File>,
    name: &std::ffi::OsStr,
) -> std::io::Result<std::fs::File> {
    use nix::fcntl::OFlag;
    let flags = OFlag::O_RDONLY
        | OFlag::O_NOFOLLOW
        | OFlag::O_NONBLOCK
        | OFlag::O_CLOEXEC
        | OFlag::O_NOCTTY;
    let fd = match parent {
        Some(parent) => nix::fcntl::openat(parent, name, flags, nix::sys::stat::Mode::empty()),
        None => nix::fcntl::open(name, flags, nix::sys::stat::Mode::empty()),
    }?;
    Ok(std::fs::File::from(fd))
}
