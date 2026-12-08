//! Parses the counters of a cgroup v2 `cpu.stat` file.

/// The `cpu.stat` counters [`parse_cgroup_cpu_stat`] reads; a key the
/// content does not carry is `None`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CgroupCpuStat {
    pub usage_usec: Option<u64>,
    pub nr_throttled: Option<u64>,
    pub throttled_usec: Option<u64>,
}

impl CgroupCpuStat {
    /// True when all three counters are `None`.
    pub fn is_empty(&self) -> bool {
        self.usage_usec.is_none() && self.nr_throttled.is_none() && self.throttled_usec.is_none()
    }
}

/// Reads `usage_usec`, `nr_throttled` and `throttled_usec` from `cpu.stat`
/// content. A line without exactly two whitespace-separated fields, or whose
/// value is not a `u64`, is skipped; when a key appears on several lines, the
/// last valid one wins.
pub fn parse_cgroup_cpu_stat(content: &str) -> CgroupCpuStat {
    let mut stat = CgroupCpuStat::default();
    for line in content.lines() {
        let mut fields = line.split_whitespace();
        let (Some(key), Some(raw_value), None) = (fields.next(), fields.next(), fields.next())
        else {
            continue;
        };
        let Ok(value) = raw_value.parse::<u64>() else {
            continue;
        };
        match key {
            "usage_usec" => stat.usage_usec = Some(value),
            "nr_throttled" => stat.nr_throttled = Some(value),
            "throttled_usec" => stat.throttled_usec = Some(value),
            _ => {}
        }
    }
    stat
}
