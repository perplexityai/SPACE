//! Parses cgroup v2 flat-keyed files, one `key value` pair per line.

/// The value of a `key value` line, as in `cpu.stat`, `memory.stat`, and
/// `memory.events`.
/// `cgroup.events` has the same format. Each line splits at its first space
/// and the value is trimmed. The first line whose key matches and whose value
/// parses as a `u64` wins; `None` when there is no such line.
pub fn keyed_u64(content: &str, key: &str) -> Option<u64> {
    content.lines().find_map(|line| {
        let (name, value) = line.split_once(' ')?;
        (name == key).then(|| value.trim().parse().ok()).flatten()
    })
}

#[cfg(test)]
mod tests;
