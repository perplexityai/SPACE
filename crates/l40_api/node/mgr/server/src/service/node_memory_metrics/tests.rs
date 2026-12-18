use pplx_space_cgroup_v2::memory::{CgroupMemoryEvents, CgroupMemoryState, CgroupReclaimCounters};

use super::{cumulative_counters, growth};
use crate::metrics::node_memory::CumulativeFamily::{Events, LocalEvents, Stat};

fn state(max: u64, local_max: Option<u64>, refaults: Option<u64>) -> CgroupMemoryState {
    CgroupMemoryState {
        events: CgroupMemoryEvents {
            max,
            ..CgroupMemoryEvents::default()
        },
        events_local: local_max.map(|max| CgroupMemoryEvents {
            max,
            ..CgroupMemoryEvents::default()
        }),
        reclaim: CgroupReclaimCounters {
            workingset_refault_file: refaults,
            ..CgroupReclaimCounters::default()
        },
        ..CgroupMemoryState::default()
    }
}

#[test]
fn counters_label_each_event_and_skip_stats_the_kernel_does_not_report() {
    let events = |base: u64| CgroupMemoryEvents {
        low: base + 1,
        high: base + 2,
        max: base + 3,
        oom: base + 4,
        oom_kill: base + 5,
        oom_group_kill: base + 6,
    };
    let full = CgroupMemoryState {
        events: events(0),
        events_local: Some(events(10)),
        reclaim: CgroupReclaimCounters {
            workingset_refault_file: Some(40),
            pgscan_direct: Some(41),
            ..CgroupReclaimCounters::default()
        },
        ..CgroupMemoryState::default()
    };
    assert_eq!(
        cumulative_counters(&full),
        [
            (Events, "low", 1),
            (Events, "high", 2),
            (Events, "max", 3),
            (Events, "oom", 4),
            (Events, "oom_kill", 5),
            (Events, "oom_group_kill", 6),
            (LocalEvents, "low", 11),
            (LocalEvents, "high", 12),
            (LocalEvents, "max", 13),
            (LocalEvents, "oom", 14),
            (LocalEvents, "oom_kill", 15),
            (LocalEvents, "oom_group_kill", 16),
            (Stat, "workingset_refault_file", 40),
            (Stat, "pgscan_direct", 41),
        ]
    );

    // Without memory.events.local or memory.stat counters, only the
    // hierarchical events remain.
    let bare = cumulative_counters(&state(9, None, None));
    assert!(bare.iter().all(|c| c.0 == Events));
    assert_eq!(bare.len(), 6);
}

#[test]
fn growth_counts_increases_and_rebaselines_after_a_reset() {
    let reading = |max, local_max, refaults| cumulative_counters(&state(max, local_max, refaults));
    let first = reading(7, Some(1), Some(100));
    let second = reading(10, Some(1), Some(150));
    assert_eq!(
        growth(&first, &second),
        [(Events, "max", 3), (Stat, "workingset_refault_file", 50)]
    );
    assert_eq!(growth(&second, &second), []);
    // A recreated cgroup restarts its counters below the previous reading:
    // nothing counts, and the new values are the next baseline.
    let reset = reading(1, Some(0), Some(5));
    assert_eq!(growth(&second, &reset), []);
    assert_eq!(
        growth(&reset, &reading(2, Some(1), Some(5))),
        [(Events, "max", 1), (LocalEvents, "max", 1)]
    );
    // Every hierarchical and local event key reports its own growth.
    let events = |base: u64| CgroupMemoryEvents {
        low: base + 1,
        high: base + 2,
        max: base + 3,
        oom: base + 4,
        oom_kill: base + 5,
        oom_group_kill: base + 6,
    };
    let all_events = |hierarchical: u64, local: u64| {
        cumulative_counters(&CgroupMemoryState {
            events: events(hierarchical),
            events_local: Some(events(local)),
            ..CgroupMemoryState::default()
        })
    };
    assert_eq!(
        growth(&all_events(0, 0), &all_events(10, 20)),
        [
            (Events, "low", 10),
            (Events, "high", 10),
            (Events, "max", 10),
            (Events, "oom", 10),
            (Events, "oom_kill", 10),
            (Events, "oom_group_kill", 10),
            (LocalEvents, "low", 20),
            (LocalEvents, "high", 20),
            (LocalEvents, "max", 20),
            (LocalEvents, "oom", 20),
            (LocalEvents, "oom_kill", 20),
            (LocalEvents, "oom_group_kill", 20),
        ]
    );
    // A counter at zero is a baseline like any other, and a counter that fell
    // to zero records no growth.
    let hierarchical = |events: CgroupMemoryEvents| {
        cumulative_counters(&CgroupMemoryState {
            events,
            ..CgroupMemoryState::default()
        })
    };
    let before = CgroupMemoryEvents {
        low: 0,
        high: 0,
        max: 0,
        oom: 3,
        oom_kill: 2,
        oom_group_kill: 0,
    };
    let after = CgroupMemoryEvents {
        low: 2,
        high: 1,
        max: 0,
        oom: 0,
        oom_kill: 0,
        oom_group_kill: 4,
    };
    assert_eq!(
        growth(&hierarchical(before), &hierarchical(after)),
        [
            (Events, "low", 2),
            (Events, "high", 1),
            (Events, "oom_group_kill", 4)
        ]
    );
    // A counter that appears only in the current reading has no baseline.
    let without = reading(2, None, None);
    assert_eq!(growth(&without, &reading(2, Some(4), Some(9))), []);
}
