//! Distributions of memory charged to resident VM jailer cgroups.

use std::time::Duration;

use pplx_space_cgroup_v2::memory::CgroupMemoryLimit;
use pplx_space_metrics_emit::{counter, distribution, gauge, metric_vocabulary, tag};
use pplx_space_node_runtime_core::cgroup::DEFAULT_SANDBOX_MEMORY_HEADROOM_MIB;

const GIB: u64 = 1024 * 1024 * 1024;
const HEADROOM_BYTES: u64 = DEFAULT_SANDBOX_MEMORY_HEADROOM_MIB * 1024 * 1024;

metric_vocabulary! {
    CgroupLimitBucket {
        UpTo1Gib => "le_1gib_plus_headroom",
        UpTo2Gib => "1_to_2gib_plus_headroom",
        UpTo4Gib => "2_to_4gib_plus_headroom",
        UpTo8Gib => "4_to_8gib_plus_headroom",
        UpTo16Gib => "8_to_16gib_plus_headroom",
        Over16Gib => "gt_16gib_plus_headroom",
        Unlimited => "unlimited",
        Unknown => "unknown",
    }
}

impl CgroupLimitBucket {
    pub(crate) fn from_memory_max(limit: CgroupMemoryLimit) -> Self {
        match limit {
            CgroupMemoryLimit::Unlimited => Self::Unlimited,
            CgroupMemoryLimit::Unknown => Self::Unknown,
            CgroupMemoryLimit::Limited(bytes) => {
                match bytes.saturating_sub(HEADROOM_BYTES).div_ceil(GIB) {
                    0..=1 => Self::UpTo1Gib,
                    2 => Self::UpTo2Gib,
                    3..=4 => Self::UpTo4Gib,
                    5..=8 => Self::UpTo8Gib,
                    9..=16 => Self::UpTo16Gib,
                    _ => Self::Over16Gib,
                }
            }
        }
    }
}

pub(crate) fn sweep_truncated() {
    counter("sandbox.cgroup.memory.sweep_truncated", 1, &[]);
}

metric_vocabulary! {
    AgeBucket {
        Under1m => "lt_1m",
        Under5m => "1_to_5m",
        Under15m => "5_to_15m",
        Under60m => "15_to_60m",
        AtLeast60m => "ge_60m",
        Unknown => "unknown",
    }
}

impl AgeBucket {
    pub(crate) fn from_age_secs(age_secs: Option<i64>) -> Self {
        match age_secs {
            Some(0..=59) => Self::Under1m,
            Some(60..=299) => Self::Under5m,
            Some(300..=899) => Self::Under15m,
            Some(900..=3599) => Self::Under60m,
            Some(3600..) => Self::AtLeast60m,
            _ => Self::Unknown,
        }
    }
}

pub(crate) fn emit(
    current_bytes: u64,
    anon_bytes: Option<u64>,
    cgroup_limit: CgroupLimitBucket,
    age: AgeBucket,
) {
    let tags = &[
        tag("cgroup_limit_bucket", cgroup_limit),
        tag("age_bucket", age),
    ];
    distribution(
        "sandbox.cgroup.memory.current_bytes",
        current_bytes as f64,
        tags,
    );
    if let Some(bytes) = anon_bytes {
        distribution("sandbox.cgroup.memory.anon_bytes", bytes as f64, tags);
    }
}

/// Growth of one VM cgroup's cumulative counters over `elapsed`. A counter
/// that is unknown in either sample, or that went backwards, is `None`.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct VmCgroupGrowth {
    /// The time the growth covers: since the VM's previous sample, or for a
    /// new cgroup, since the earliest time it can have been created.
    pub(crate) elapsed: Duration,
    /// `workingset_refault_file` of `memory.stat`, in pages: file pages,
    /// including guest memory backed by a snapshot file, read back in soon
    /// after this cgroup reclaimed them.
    pub(crate) refault_file: Option<u64>,
    /// `max` of `memory.events.local`: times this cgroup reached its own
    /// `memory.max`.
    pub(crate) local_max_events: Option<u64>,
    /// `rbytes` of `io.stat`, per device.
    pub(crate) io_read_bytes: Option<u64>,
}

/// One VM's counter growth as per-second rates, tagged like [`emit`].
pub(crate) fn emit_growth(
    growth: &VmCgroupGrowth,
    cgroup_limit: CgroupLimitBucket,
    age: AgeBucket,
) {
    let seconds = growth.elapsed.as_secs_f64();
    if seconds <= 0.0 {
        return;
    }
    let tags = &[
        tag("cgroup_limit_bucket", cgroup_limit),
        tag("age_bucket", age),
    ];
    for (name, value) in [
        (
            "sandbox.cgroup.memory.workingset_refault_file_per_sec",
            growth.refault_file,
        ),
        (
            "sandbox.cgroup.memory.local_max_events_per_sec",
            growth.local_max_events,
        ),
        ("sandbox.cgroup.io.read_bytes_per_sec", growth.io_read_bytes),
    ] {
        if let Some(value) = value {
            distribution(name, value as f64 / seconds, tags);
        }
    }
}

/// How many VM cgroups sampled in the latest sweep reached their own
/// `memory.max` since their previous sample.
pub(crate) fn vms_with_max_events(count: usize) {
    gauge(
        "sandbox.cgroup.memory.vms_with_max_events",
        count as f64,
        &[],
    );
}
