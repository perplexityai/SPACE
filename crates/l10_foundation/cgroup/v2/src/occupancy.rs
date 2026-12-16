//! Reads whether a cgroup v2 directory has live tasks, and which task IDs it lists.

use std::fs;
use std::path::Path;

/// `Ok(true)` for `populated 0`, or when reading `cgroup.events` fails with
/// `NotFound` and the directory itself is absent. Every other read or parse
/// failure is an error.
pub fn cgroup_is_quiescent(path: &Path) -> std::io::Result<bool> {
    match read_cgroup_populated(path) {
        Ok(populated) => Ok(!populated),
        Err(error)
            if error.kind() == std::io::ErrorKind::NotFound
                && matches!(fs::symlink_metadata(path), Err(error) if error.kind() == std::io::ErrorKind::NotFound) =>
        {
            Ok(true)
        }
        Err(error) => Err(error),
    }
}

/// The `nr_dying_descendants` field of `cgroup.stat`: removed descendant
/// cgroups the kernel still holds, typically because page cache or other
/// memory is still charged to them. `None` when the field is missing or does
/// not parse; an unreadable file returns the read error unchanged.
pub fn read_nr_dying_descendants(path: &Path) -> std::io::Result<Option<u64>> {
    let stat = fs::read_to_string(path.join("cgroup.stat"))?;
    Ok(crate::flat_keyed::keyed_u64(&stat, "nr_dying_descendants"))
}

/// Reads the `populated` field of `cgroup.events`. An unreadable file returns
/// the read error unchanged (`NotFound` when the file or the directory is
/// missing). Otherwise the first line whose fields are exactly `populated 0`
/// or `populated 1` decides, and other lines are skipped; a file with no such
/// line is an `InvalidData` error, never `false`.
pub fn read_cgroup_populated(path: &Path) -> std::io::Result<bool> {
    let events = fs::read_to_string(path.join("cgroup.events"))?;
    for line in events.lines() {
        let fields: Vec<_> = line.split_whitespace().collect();
        match fields.as_slice() {
            ["populated", "0"] => return Ok(false),
            ["populated", "1"] => return Ok(true),
            _ => {}
        }
    }
    Err(std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        "missing or invalid cgroup populated field",
    ))
}

/// Reads the cgroup-v2 `populated` flag from `cgroup.events`.
///
/// `cgroup.procs` lists only thread-group leaders, so a lingering non-leader
/// thread (e.g. a thread finishing teardown after the
/// leader has exited) does not appear there even though it still holds the
/// cgroup. The kernel `populated` flag accounts for any live task in the
/// cgroup or its descendants, so it is the authoritative "is this cgroup still
/// occupied?" signal. A missing/unreadable `cgroup.events` is treated as not
/// populated.
pub fn cgroup_populated(cgroup_path: &Path) -> bool {
    let Ok(contents) = fs::read_to_string(cgroup_path.join("cgroup.events")) else {
        return false;
    };
    contents.lines().any(|line| {
        let mut fields = line.split_whitespace();
        fields.next() == Some("populated") && fields.next() == Some("1")
    })
}

/// PIDs in `cgroup.procs`. An unreadable file reads as no PIDs; use
/// [`cgroup_process_ids_result`] to tell the two apart.
pub fn cgroup_process_ids(cgroup_path: &Path) -> Vec<u32> {
    cgroup_process_ids_result(cgroup_path).unwrap_or_default()
}

pub fn cgroup_process_ids_result(cgroup_path: &Path) -> Result<Vec<u32>, std::io::Error> {
    cgroup_task_ids_result(cgroup_path, "cgroup.procs")
}

/// IDs listed in `cgroup_path.join(task_file)`, where `task_file` names a task
/// file such as `cgroup.procs` or `cgroup.threads`. Lines that are not IDs are
/// skipped.
pub fn cgroup_task_ids_result(
    cgroup_path: &Path,
    task_file: &str,
) -> Result<Vec<u32>, std::io::Error> {
    Ok(fs::read_to_string(cgroup_path.join(task_file))?
        .lines()
        .filter_map(|line| line.trim().parse::<u32>().ok())
        .collect())
}

#[cfg(test)]
mod tests;
