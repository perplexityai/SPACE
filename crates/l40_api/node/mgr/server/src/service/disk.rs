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

/// Bytes under one measured path.
pub(super) struct BtrfsDiskUsage {
    /// Logical bytes of the path's files whose data was written at or after
    /// the caller's [`WrittenSince`] cutoff, from extent generations (see
    /// [`pplx_space_btrfs::fd::written_bytes`]). With
    /// [`WrittenSince::Always`] that is all of the files' data. With a sandbox
    /// root as owner, a reflink or snapshot keeps the generation the data was
    /// written in, so this counts data written since the root was created
    /// wherever it was later cloned within it (an exported checkpoint, a
    /// rollback, a restored instance), and excludes template data the node
    /// already held. It is a time-based estimate, not provenance: a template
    /// first fetched to this node after the root was created, as a cold
    /// cross-node restore does, counts toward that sandbox too. Not btrfs
    /// exclusivity, so values are not exactly additive: an owner's instance
    /// and checkpoint can share bytes counted in both.
    /// `None` with [`WrittenSince::Unmeasured`].
    pub(super) written_bytes: Option<u64>,
    /// Bytes `stat` reports allocated to the path's files, shared or not.
    pub(super) allocated_bytes: u64,
}

// Checked between kernel calls, each of which reads one bounded chunk of one
// file's items. It bounds the walk, not a call stalled on I/O or locks.
pub(super) const DISK_MEASUREMENT_BUDGET: Duration = Duration::from_secs(30);
const MEASUREMENT_MAX_DEPTH: usize = 64;

/// Where [`btrfs_extent_usage`] starts counting written bytes.
#[derive(Clone, Copy)]
pub(super) enum WrittenSince<'a> {
    /// Leave written bytes unknown; measure allocation only.
    Unmeasured,
    /// Count every extent: the logical bytes of the files' data.
    Always,
    /// Count extents written since this directory was created.
    OwnerCreation(&'a Path),
}

/// Measures the regular files under directory `path`, which must be on btrfs,
/// without following symlinks, and sums their written bytes from `since`. Each kernel call reads at most one
/// fixed-size chunk of one file's own items, so cost is bounded by the files'
/// extent-item count, never by how many subvolumes share an extent. This
/// replaces `btrfs filesystem du`, whose FIEMAP sharedness walk is one
/// unkillable ioctl whose cost grows with reflink and snapshot fan-out.
///
/// Returns `Ok(None)` when the path or its owner is gone by the time it is
/// measured.
pub(super) fn btrfs_extent_usage(
    path: &str,
    since: WrittenSince<'_>,
    budget: Duration,
) -> Result<Option<BtrfsDiskUsage>, String> {
    let deadline = Instant::now() + budget.min(DISK_MEASUREMENT_BUDGET);
    // Every target and owner is a directory; open it without following a
    // symlinked ancestor in the group-writable cache.
    let open = |path: &Path| {
        super::trusted_paths::open_directory(path).map_err(super::trusted_paths::io_error)
    };
    let root = match open(Path::new(path)) {
        Ok(root) => root,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(format!("open {path}: {error}")),
    };
    if !crate::btrfs::is_on_btrfs(&root).map_err(|error| format!("statfs {path}: {error}"))? {
        return Err(format!("{path} is not on btrfs"));
    }
    let since = match since {
        WrittenSince::Unmeasured => None,
        WrittenSince::Always => Some(0),
        WrittenSince::OwnerCreation(owner) => {
            match open(owner).and_then(|owner| crate::btrfs::inode_generation(&owner)) {
                Ok(generation) => Some(generation),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
                Err(error) => return Err(format!("owner of {path}: {error}")),
            }
        }
    };
    let mut usage = BtrfsDiskUsage {
        written_bytes: since.map(|_| 0),
        allocated_bytes: 0,
    };
    let mut linked = std::collections::HashSet::new();
    let measured = measure_inode(&root, since, deadline, 0, &mut usage, &mut linked);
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
    since: Option<u64>,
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
        usage.allocated_bytes = usage
            .allocated_bytes
            .saturating_add(metadata.blocks().saturating_mul(512));
        if let (Some(since), Some(written)) = (since, usage.written_bytes.as_mut()) {
            *written = written.saturating_add(crate::btrfs::written_bytes(file, since, deadline)?);
        }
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
        let child = match open_measured(file, std::ffi::OsStr::from_bytes(name.to_bytes())) {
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
        match measure_inode(&child, since, deadline, depth + 1, usage, linked) {
            // A nested subvolume or inode deleted while it was being read.
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            result => result?,
        }
    }
    Ok(())
}

/// Opens a child without following a symlink or blocking on a FIFO, readable
/// so btrfs accepts the descriptor for tree search.
fn open_measured(parent: &std::fs::File, name: &std::ffi::OsStr) -> std::io::Result<std::fs::File> {
    use nix::fcntl::OFlag;
    let flags = OFlag::O_RDONLY
        | OFlag::O_NOFOLLOW
        | OFlag::O_NONBLOCK
        | OFlag::O_CLOEXEC
        | OFlag::O_NOCTTY;
    let fd = nix::fcntl::openat(parent, name, flags, nix::sys::stat::Mode::empty())?;
    Ok(std::fs::File::from(fd))
}
