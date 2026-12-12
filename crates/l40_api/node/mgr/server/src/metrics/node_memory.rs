//! node-manager's memory gauges for the sandbox cgroup parent
//! (`/sys/fs/cgroup/space`), which holds every sandbox's VM and sidecar
//! cgroups and carries the node's aggregate sandbox `memory.max`.

use pplx_space_cgroup_v2::io::CgroupIoGrowth;
use pplx_space_cgroup_v2::memory::CgroupMemoryState;
use pplx_space_metrics_emit::{counter, gauge, tag};

/// One reading of the parent cgroup. Byte gauges the kernel does not report
/// are skipped, as is `max_bytes` when the parent is unlimited.
pub fn space_cgroup(state: &CgroupMemoryState) {
    let bytes = |name: &str, value: Option<u64>| {
        if let Some(value) = value {
            gauge(name, value as f64, &[]);
        }
    };
    bytes("node_memory.space_cgroup.max_bytes", state.max_bytes);
    bytes(
        "node_memory.space_cgroup.current_bytes",
        Some(state.current_bytes),
    );
    let stat = &state.stat;
    bytes("node_memory.space_cgroup.anon_bytes", stat.anon);
    bytes("node_memory.space_cgroup.file_bytes", stat.file);
    bytes("node_memory.space_cgroup.kernel_bytes", stat.kernel);
    bytes("node_memory.space_cgroup.pagetables_bytes", stat.pagetables);
    bytes(
        "node_memory.space_cgroup.sec_pagetables_bytes",
        stat.sec_pagetables,
    );
    bytes("node_memory.space_cgroup.shmem_bytes", stat.shmem);
    bytes(
        "node_memory.space_cgroup.file_mapped_bytes",
        stat.file_mapped,
    );
    bytes("node_memory.space_cgroup.file_dirty_bytes", stat.file_dirty);
    bytes(
        "node_memory.space_cgroup.file_writeback_bytes",
        stat.file_writeback,
    );
    bytes(
        "node_memory.space_cgroup.active_file_bytes",
        stat.active_file,
    );
    bytes(
        "node_memory.space_cgroup.inactive_file_bytes",
        stat.inactive_file,
    );
    if let Some(pressure) = state.pressure {
        gauge(
            "node_memory.space_cgroup.psi_some_avg10",
            pressure.some_avg10,
            &[],
        );
        gauge(
            "node_memory.space_cgroup.psi_full_avg10",
            pressure.full_avg10,
            &[],
        );
    }
}

/// A family of the parent's cumulative kernel counters. Each is emitted as a
/// per-process growth counter and a cumulative gauge under the same tag.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CumulativeFamily {
    /// `memory.events`, tagged `event`. Hierarchical: unless cgroup2 is
    /// mounted with `memory_localevents`, it includes every descendant VM and
    /// sidecar cgroup reaching its own limit.
    Events,
    /// `memory.events.local`, tagged `event`: the parent reaching its own
    /// limit, without descendants.
    LocalEvents,
    /// Reclaim and refault counters of `memory.stat`, tagged `stat` with the
    /// kernel's key. Hierarchical, in pages or events.
    Stat,
}

impl CumulativeFamily {
    /// The growth counter name, cumulative gauge name and tag key.
    const fn names(self) -> (&'static str, &'static str, &'static str) {
        match self {
            Self::Events => (
                "node_memory.space_cgroup.events",
                "node_memory.space_cgroup.events_cumulative",
                "event",
            ),
            Self::LocalEvents => (
                "node_memory.space_cgroup.local_events",
                "node_memory.space_cgroup.local_events_cumulative",
                "event",
            ),
            Self::Stat => (
                "node_memory.space_cgroup.memory_stat",
                "node_memory.space_cgroup.memory_stat_cumulative",
                "stat",
            ),
        }
    }
}

/// The growth of one parent counter since the previous reading in this
/// process.
pub fn space_cgroup_growth(family: CumulativeFamily, key: &'static str, count: u64) {
    let (name, _, tag_key) = family.names();
    counter(name, count, &[tag(tag_key, key)]);
}

/// One parent counter's cumulative value, as the kernel reports it. Unlike
/// [`space_cgroup_growth`], it needs no earlier reading in the same process,
/// so a delta across node-manager restarts still counts what happened
/// between the old process's last reading and the new one's first.
/// Not `*_total`: Prometheus already publishes the counters under that.
pub fn space_cgroup_cumulative(family: CumulativeFamily, key: &'static str, total: u64) {
    let (_, name, tag_key) = family.names();
    gauge(name, total as f64, &[tag(tag_key, key)]);
}

/// Bytes the parent and its descendants read and wrote through block
/// devices since the previous `io.stat` reading in this process, tagged
/// `direction` (`read`, `write`). No cumulative gauge: the kernel drops a
/// removed device's line, so a sum over the listed devices is not a counter.
pub fn space_cgroup_io_growth(growth: CgroupIoGrowth) {
    for (direction, bytes) in [("read", growth.read), ("write", growth.written)] {
        if bytes > 0 {
            counter(
                "node_memory.space_cgroup.io_bytes",
                bytes,
                &[tag("direction", direction)],
            );
        }
    }
}

/// `nr_dying_descendants` of the parent's `cgroup.stat`: removed descendant
/// cgroups the kernel has not yet destroyed, for example because memory such
/// as page cache is still charged to them.
pub fn space_cgroup_dying_descendants(count: u64) {
    gauge(
        "node_memory.space_cgroup.dying_descendants",
        count as f64,
        &[],
    );
}

/// Whether the last parent cgroup read succeeded, so a stale byte gauge is
/// distinguishable from a node that stopped reporting.
pub fn space_cgroup_read_success(success: bool) {
    gauge(
        "node_memory.space_cgroup.read_success",
        f64::from(success),
        &[],
    );
}

/// The parent's [`CgroupMemoryState::headroom_bytes`]. Skipped when the
/// parent is unlimited or its unreclaimable memory is unknown.
pub fn space_cgroup_headroom(state: &CgroupMemoryState) {
    if let Some(headroom) = state.headroom_bytes() {
        gauge(
            "node_memory.space_cgroup.headroom_bytes",
            headroom as f64,
            &[],
        );
    }
}

/// The growth memory admission booked for the node's existing leases in its
/// latest decision against `limit` (`host`): each VM's remaining room toward
/// its booking level, as that check counted it.
pub fn admission_booked_growth(limit: &'static str, booked_growth_mib: u64) {
    gauge(
        "node_memory.admission.booked_growth_bytes",
        booked_growth_mib.saturating_mul(1024 * 1024) as f64,
        &[tag("limit", limit)],
    );
}

/// The outcome of memory admission for one new lease.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MemoryAdmissionOutcome {
    Accepted,
    InsufficientCapacity,
    RequirementOverflow,
    ConfiguredBoundExceeded,
    NodeMemoryUnobservable,
    ReservationsUnobservable,
}

impl MemoryAdmissionOutcome {
    const fn decision(self) -> &'static str {
        match self {
            Self::Accepted => "accepted",
            Self::InsufficientCapacity
            | Self::RequirementOverflow
            | Self::ConfiguredBoundExceeded => "refused",
            Self::NodeMemoryUnobservable | Self::ReservationsUnobservable => "unavailable",
        }
    }

    const fn reason(self) -> &'static str {
        match self {
            Self::Accepted => "capacity_available",
            Self::InsufficientCapacity => "insufficient_capacity",
            Self::RequirementOverflow => "requirement_overflow",
            Self::ConfiguredBoundExceeded => "configured_bound_exceeded",
            Self::NodeMemoryUnobservable => "node_memory_unobservable",
            Self::ReservationsUnobservable => "reservations_unobservable",
        }
    }
}

/// One memory-admission decision for a new lease, tagged `decision`
/// (`accepted`, `refused` or `unavailable`) and `reason`.
pub fn admission_decision(outcome: MemoryAdmissionOutcome) {
    counter(
        "node_memory.admission.decisions",
        1,
        &[
            tag("decision", outcome.decision()),
            tag("reason", outcome.reason()),
        ],
    );
}
