//! Parses `/proc/<pid>/fdinfo/<fd>`.

/// `mnt_id:` from `/proc/<pid>/fdinfo/<fd>`.
pub fn parse_fdinfo_mount_id(fdinfo: &str) -> Option<u64> {
    fdinfo.lines().find_map(|line| {
        line.strip_prefix("mnt_id:")
            .and_then(|value| value.trim().parse().ok())
    })
}

#[cfg(test)]
mod tests;
