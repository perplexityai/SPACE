//! Deferred deletion of the backings that restore staging replaces.
//!
//! A restore stages a downloaded `.luks` backing over the instance's current
//! one. On btrfs, dropping the last link to a large CoW file is not cheap:
//! the unlink evicts the inode and frees each of its extents synchronously,
//! and the delayed references it queues can stall the next fsync or
//! transaction commit for seconds. Paying that inside a prepare puts it on
//! the restore's critical path.
//!
//! So restore staging swaps the new file into place with `RENAME_EXCHANGE`
//! and renames the replaced inode into [`TRASH_DIR`], a root-owned `0700`
//! directory inside the same instance directory. Both are O(1) directory
//! updates in one subvolume. This module's reaper then unlinks trashed
//! files in the background, one at a time with a pause between them, so the
//! extent frees and their delayed references are spread out instead of
//! landing in one burst behind a restore.
//!
//! Trash is reaped across restarts: the reaper scans every sandbox's
//! instance at start and periodically, not only the files this process
//! trashed. Nothing leaks past a sandbox either: the trash directory lives
//! inside `instance/`, which the instance deletion removes whole.

use std::ffi::{OsStr, OsString};
use std::fs::File;
use std::io;
use std::os::unix::ffi::OsStrExt as _;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use nix::fcntl::{OFlag, openat};
use nix::sys::stat::Mode;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::metrics::node_manager::StageTrashReapOutcome as Outcome;

/// The trash directory's name inside an instance directory. Hidden, and not
/// ending in `.luks`, so instance inventories never mistake it for a backing.
pub(crate) const TRASH_DIR: &str = ".stage-trash";

/// Pause between two deletes, so their extent frees don't queue up behind
/// one another in the same transaction.
const REAP_PAUSE: Duration = Duration::from_secs(2);
/// Rescan interval when nothing wakes the reaper, to pick up trash left by
/// an earlier process or a wake that raced a scan.
const RESCAN_INTERVAL: Duration = Duration::from_secs(5 * 60);
/// Files queued per scan; the rest wait for the next pass.
const SCAN_LIMIT: usize = 256;

static WAKE: tokio::sync::Notify = tokio::sync::Notify::const_new();

const DIRECTORY: OFlag = OFlag::O_RDONLY
    .union(OFlag::O_DIRECTORY)
    .union(OFlag::O_NOFOLLOW)
    .union(OFlag::O_CLOEXEC);

/// Tell the reaper there is new trash. Callable from any thread.
pub(crate) fn wake() {
    WAKE.notify_one();
}

/// Open (creating it if needed) the trash directory inside `dir`. Refuses
/// anything this process can't trust as its own private directory on the
/// same filesystem as `dir`: a symlink, a non-directory, a directory owned
/// by another user or open to group or others, or one on another device.
pub(crate) fn open_trash_dir(dir: &File) -> io::Result<File> {
    use std::os::unix::fs::MetadataExt as _;
    match nix::sys::stat::mkdirat(dir, TRASH_DIR, Mode::S_IRWXU) {
        Ok(()) | Err(nix::errno::Errno::EEXIST) => {}
        Err(errno) => return Err(errno.into()),
    }
    let trash = File::from(openat(dir, TRASH_DIR, DIRECTORY, Mode::empty())?);
    let meta = trash.metadata()?;
    let parent = dir.metadata()?;
    if meta.uid() != nix::unistd::geteuid().as_raw()
        || meta.mode() & 0o077 != 0
        || meta.dev() != parent.dev()
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "staging trash directory is not a private directory on this filesystem",
        ));
    }
    Ok(trash)
}

/// Spawn the background reaper over every sandbox under the node's sandbox
/// cache directory.
pub(crate) fn start_stage_trash_reaper(shutdown: CancellationToken, task_tracker: &TaskTracker) {
    let root = PathBuf::from(pplx_space_host_layout::paths::SANDBOX_CACHE_DIR);
    task_tracker.spawn(run_loop(root, shutdown, REAP_PAUSE, RESCAN_INTERVAL));
}

async fn run_loop(root: PathBuf, shutdown: CancellationToken, pause: Duration, rescan: Duration) {
    loop {
        let scan_root = root.clone();
        let queued = match tokio::task::spawn_blocking(move || scan(&scan_root, SCAN_LIMIT)).await {
            Ok(Ok(queued)) => queued,
            Ok(Err(error)) => {
                tracing::warn!(%error, root = %root.display(), "staging trash scan failed");
                Vec::new()
            }
            Err(error) => {
                tracing::warn!(%error, "staging trash scan task failed");
                Vec::new()
            }
        };
        let full = queued.len() >= SCAN_LIMIT;
        for entry in queued {
            let reap_root = root.clone();
            let started = Instant::now();
            let outcome = match tokio::task::spawn_blocking(move || reap(&reap_root, &entry)).await
            {
                Ok(Ok(outcome)) => outcome,
                Ok(Err(error)) => {
                    tracing::warn!(%error, "staging trash delete failed; retrying next scan");
                    Outcome::Failed
                }
                Err(error) => {
                    tracing::warn!(%error, "staging trash delete task failed");
                    Outcome::Failed
                }
            };
            crate::metrics::node_manager::stage_trash_reap(
                outcome,
                started.elapsed().as_secs_f64() * 1000.0,
            );
            tokio::select! {
                biased;
                () = shutdown.cancelled() => return,
                () = tokio::time::sleep(pause) => {}
            }
        }
        if full {
            // More trash than one pass takes: keep going without waiting.
            continue;
        }
        tokio::select! {
            biased;
            () = shutdown.cancelled() => return,
            () = WAKE.notified() => {}
            () = tokio::time::sleep(rescan) => {}
        }
    }
}

/// One trashed file: the sandbox directory's name and the file's name in its
/// instance's trash.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TrashEntry {
    sandbox: OsString,
    name: OsString,
}

/// List up to `limit` trashed files across every sandbox under `root`.
/// Unreadable sandboxes are skipped (and retried on the next scan); only an
/// unreadable `root` is an error.
pub(crate) fn scan(root: &Path, limit: usize) -> io::Result<Vec<TrashEntry>> {
    let mut queued = Vec::new();
    let entries = match std::fs::read_dir(root) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(queued),
        Err(error) => return Err(error),
    };
    for entry in entries {
        let sandbox = entry?.file_name();
        if sandbox
            .to_str()
            .and_then(|name| name.parse::<pplx_space_sandbox_model::SandboxId>().ok())
            .is_none()
        {
            continue;
        }
        let Ok(Some(trash)) = open_existing_trash(root, &sandbox) else {
            continue;
        };
        let Ok(mut dir) = nix::dir::Dir::from_fd(trash.into()) else {
            continue;
        };
        for item in dir.iter() {
            let Ok(item) = item else { break };
            let name = OsStr::from_bytes(item.file_name().to_bytes());
            if name == "." || name == ".." {
                continue;
            }
            queued.push(TrashEntry {
                sandbox: sandbox.clone(),
                name: name.to_os_string(),
            });
            if queued.len() >= limit {
                return Ok(queued);
            }
        }
    }
    Ok(queued)
}

/// Delete one trashed file. Resolves the trash directory again from `root`
/// with every component opened `O_NOFOLLOW`, and unlinks only a regular file
/// (or a stray symlink, which unlinking never follows); a directory there
/// is left alone.
pub(crate) fn reap(root: &Path, entry: &TrashEntry) -> io::Result<Outcome> {
    use nix::sys::stat::SFlag;
    let Some(trash) = open_existing_trash(root, &entry.sandbox)? else {
        return Ok(Outcome::Absent);
    };
    let stat = match nix::sys::stat::fstatat(
        &trash,
        entry.name.as_os_str(),
        nix::fcntl::AtFlags::AT_SYMLINK_NOFOLLOW,
    ) {
        Ok(stat) => stat,
        Err(nix::errno::Errno::ENOENT) => return Ok(Outcome::Absent),
        Err(errno) => return Err(errno.into()),
    };
    let kind = SFlag::from_bits_truncate(stat.st_mode) & SFlag::S_IFMT;
    if kind != SFlag::S_IFREG && kind != SFlag::S_IFLNK {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "staging trash holds an unexpected entry; leaving it",
        ));
    }
    match nix::unistd::unlinkat(
        &trash,
        entry.name.as_os_str(),
        nix::unistd::UnlinkatFlags::NoRemoveDir,
    ) {
        Ok(()) => Ok(Outcome::Succeeded),
        Err(nix::errno::Errno::ENOENT) => Ok(Outcome::Absent),
        Err(errno) => Err(errno.into()),
    }
}

/// `root/<sandbox>/instance/.stage-trash`, each component opened
/// `O_NOFOLLOW`, or `None` if any is absent.
fn open_existing_trash(root: &Path, sandbox: &OsStr) -> io::Result<Option<File>> {
    // `root` is service-derived, so a symlink above or at it (a dev host's
    // bind) is fine; everything beneath it is opened `O_NOFOLLOW`.
    let mut dir =
        match nix::fcntl::open(root, DIRECTORY.difference(OFlag::O_NOFOLLOW), Mode::empty()) {
            Ok(dir) => dir,
            Err(nix::errno::Errno::ENOENT) => return Ok(None),
            Err(errno) => return Err(errno.into()),
        };
    for name in [sandbox, OsStr::new("instance"), OsStr::new(TRASH_DIR)] {
        dir = match openat(&dir, name, DIRECTORY, Mode::empty()) {
            Ok(next) => next,
            Err(nix::errno::Errno::ENOENT) => return Ok(None),
            Err(errno) => return Err(errno.into()),
        };
    }
    Ok(Some(File::from(dir)))
}

#[cfg(test)]
mod tests;
