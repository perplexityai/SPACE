//! Requests a cgroup v2 kill through `cgroup.kill` and removes descendant cgroup directories.

use std::fs;
use std::io::Write;
use std::path::Path;

/// Writes `1` to `cgroup.kill`. `false` when the file cannot be opened or
/// written, including when the kernel has no `cgroup.kill`, so the caller has
/// to kill the tasks another way. `true` does not mean the tasks have exited.
pub fn request_cgroup_kill(cgroup_path: &Path) -> bool {
    let mut file = match fs::OpenOptions::new()
        .write(true)
        .open(cgroup_path.join("cgroup.kill"))
    {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return false,
        Err(_) => return false,
    };
    file.write_all(b"1").is_ok()
}

/// Recursively removes descendant cgroup directories bottom-up, returning the
/// count removed.
///
/// Best-effort per call: a child that still has live tasks fails its `rmdir`
/// and is left in place; a later call retries it. Control files inside a cgroup
/// are not directories and are reclaimed by the kernel when the cgroup `rmdir`
/// succeeds, so only subdirectories are descended into.
pub fn remove_child_cgroups(cgroup_path: &Path) -> usize {
    let mut removed = 0;
    let Ok(entries) = fs::read_dir(cgroup_path) else {
        return removed;
    };
    for entry in entries.flatten() {
        let Ok(file_type) = entry.file_type() else {
            continue;
        };
        if !file_type.is_dir() {
            continue;
        }
        let child = entry.path();
        removed += remove_child_cgroups(&child);
        if fs::remove_dir(&child).is_ok() {
            removed += 1;
        }
    }
    removed
}

#[cfg(test)]
mod tests;
