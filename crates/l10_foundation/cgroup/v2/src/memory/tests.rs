use super::*;

fn write_cgroup(dir: &Path, files: &[(&str, &str)]) {
    for (name, content) in files {
        std::fs::write(dir.join(name), content).unwrap();
    }
}

const STAT: &str = "anon 3000\nfile 2000\nkernel 700\nkernel_stack 50\n\
    pagetables 300\nsec_pagetables 40\npercpu 10\nshmem 100\nfile_mapped 5\n\
    file_dirty 6\nfile_writeback 7\ninactive_file 1500\nactive_file 500\n\
    workingset_refault_anon 11\nworkingset_refault_file 12\n\
    workingset_activate_anon 1\nworkingset_activate_file 13\npgscan 99\n\
    pgsteal 98\npgscan_kswapd 14\npgscan_direct 15\npgsteal_kswapd 16\n\
    pgsteal_direct 17\npgfault 1000\npgmajfault 18\n";
const EVENTS_LOCAL: &str = "low 0\nhigh 0\nmax 3\noom 0\noom_kill 0\noom_group_kill 0\n";
const EVENTS: &str = "low 0\nhigh 4\nmax 9\noom 2\noom_kill 1\noom_group_kill 0\n";
const PRESSURE: &str = "some avg10=12.50 avg60=3.00 avg300=0.10 total=987654\n\
    full avg10=4.25 avg60=1.00 avg300=0.00 total=123456\n";

#[test]
fn reads_limited_cgroup_with_pressure() {
    let dir = tempfile::tempdir().unwrap();
    write_cgroup(
        dir.path(),
        &[
            ("memory.max", "8589934592\n"),
            ("memory.current", "6100\n"),
            ("memory.stat", STAT),
            ("memory.events", EVENTS),
            ("memory.events.local", EVENTS_LOCAL),
            ("memory.pressure", PRESSURE),
        ],
    );

    let state = read_cgroup_memory_state(dir.path()).unwrap();

    assert_eq!(state.unreclaimable_bytes(), Some(3800));
    assert_eq!(state.headroom_bytes(), Some(8_589_934_592 - 3800));
    assert_eq!(
        state,
        CgroupMemoryState {
            max_bytes: Some(8_589_934_592),
            current_bytes: 6100,
            stat: CgroupMemoryStat {
                anon: Some(3000),
                file: Some(2000),
                kernel: Some(700),
                pagetables: Some(300),
                sec_pagetables: Some(40),
                shmem: Some(100),
                file_mapped: Some(5),
                file_dirty: Some(6),
                file_writeback: Some(7),
                active_file: Some(500),
                inactive_file: Some(1500),
            },
            reclaim: CgroupReclaimCounters {
                workingset_refault_file: Some(12),
                workingset_refault_anon: Some(11),
                workingset_activate_file: Some(13),
                pgmajfault: Some(18),
                pgscan_direct: Some(15),
                pgsteal_direct: Some(17),
                pgscan_kswapd: Some(14),
                pgsteal_kswapd: Some(16),
            },
            events: CgroupMemoryEvents {
                low: 0,
                high: 4,
                max: 9,
                oom: 2,
                oom_kill: 1,
                oom_group_kill: 0,
            },
            // The parent's own count, without its descendants'.
            events_local: Some(CgroupMemoryEvents {
                max: 3,
                ..CgroupMemoryEvents::default()
            }),
            pressure: Some(CgroupMemoryPressure {
                some_avg10: 12.5,
                full_avg10: 4.25,
                some_total_us: 987_654,
                full_total_us: 123_456,
            }),
        }
    );
}

#[test]
fn unlimited_cgroup_on_older_kernel_without_psi() {
    let dir = tempfile::tempdir().unwrap();
    write_cgroup(
        dir.path(),
        &[
            ("memory.max", "max\n"),
            ("memory.current", "10\n"),
            ("memory.stat", "anon 7\nfile 3\n"),
            ("memory.events", "low 0\nhigh 0\nmax 0\noom 0\noom_kill 0\n"),
        ],
    );

    let state = read_cgroup_memory_state(dir.path()).unwrap();

    assert_eq!(state.max_bytes, None);
    assert_eq!(state.headroom_bytes(), None);
    assert_eq!(state.unreclaimable_bytes(), None);
    assert_eq!(state.stat.anon, Some(7));
    assert_eq!(state.stat.kernel, None);
    assert_eq!(state.events.oom_group_kill, 0);
    assert_eq!(state.events_local, None);
    assert_eq!(state.stat.file_dirty, None);
    assert_eq!(state.reclaim, CgroupReclaimCounters::default());
    assert_eq!(state.pressure, None);
}

#[test]
fn usage_reads_reclaim_counters_and_local_max_events() {
    let dir = tempfile::tempdir().unwrap();
    write_cgroup(
        dir.path(),
        &[
            ("memory.max", "max\n"),
            ("memory.current", "10\n"),
            ("memory.stat", STAT),
            ("memory.events.local", EVENTS_LOCAL),
        ],
    );
    let usage = read_cgroup_memory_usage(dir.path()).unwrap();
    assert_eq!(usage.local_max_events, Some(3));
    assert_eq!(usage.reclaim.workingset_refault_file, Some(12));
    assert_eq!(usage.reclaim.pgmajfault, Some(18));

    // Unreadable stat and event files leave the counters unknown, not zero.
    std::fs::remove_file(dir.path().join("memory.stat")).unwrap();
    std::fs::remove_file(dir.path().join("memory.events.local")).unwrap();
    let usage = read_cgroup_memory_usage(dir.path()).unwrap();
    assert_eq!(usage.current_bytes, 10);
    assert_eq!(usage.anon_bytes, None);
    assert_eq!(usage.local_max_events, None);
    assert_eq!(usage.reclaim, CgroupReclaimCounters::default());
}

#[test]
fn rejects_missing_or_malformed_required_files() {
    let dir = tempfile::tempdir().unwrap();
    assert_eq!(
        read_cgroup_memory_state(dir.path()).unwrap_err().kind(),
        io::ErrorKind::NotFound
    );

    write_cgroup(
        dir.path(),
        &[
            ("memory.max", "lots\n"),
            ("memory.current", "10\n"),
            ("memory.stat", STAT),
            ("memory.events", EVENTS),
        ],
    );
    let error = read_cgroup_memory_state(dir.path()).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);

    for (file, content) in [
        ("memory.stat", "anon invalid\n"),
        ("memory.events", "oom invalid\n"),
        ("memory.stat", "anon\n"),
        ("memory.events", "max\n"),
    ] {
        write_cgroup(
            dir.path(),
            &[
                ("memory.max", "max\n"),
                ("memory.stat", STAT),
                ("memory.events", EVENTS),
                (file, content),
            ],
        );
        let error = read_cgroup_memory_state(dir.path()).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData, "{file}");
    }
}

#[test]
fn malformed_local_events_leave_the_other_readings() {
    let dir = tempfile::tempdir().unwrap();
    write_cgroup(
        dir.path(),
        &[
            ("memory.max", "max\n"),
            ("memory.current", "10\n"),
            ("memory.stat", STAT),
            ("memory.events", EVENTS),
            ("memory.events.local", "max invalid\n"),
        ],
    );
    let state = read_cgroup_memory_state(dir.path()).unwrap();
    assert_eq!(state.events_local, None);
    assert_eq!(state.current_bytes, 10);
    assert_eq!(state.events.max, 9);
    assert_eq!(state.reclaim.pgmajfault, Some(18));
    // A key without a value is malformed, not a counter that never fired: a
    // false 0 would make the next valid reading count its whole value.
    std::fs::write(dir.path().join("memory.events.local"), "max\n").unwrap();
    let state = read_cgroup_memory_state(dir.path()).unwrap();
    assert_eq!(state.events_local, None);
    assert_eq!(state.events.max, 9);
}

#[test]
fn malformed_file_cache_breakdown_leaves_the_other_readings() {
    let dir = tempfile::tempdir().unwrap();
    for key in [
        "file_mapped",
        "file_dirty",
        "file_writeback",
        "active_file",
        "inactive_file",
    ] {
        let stat: String = STAT
            .lines()
            .map(|line| match line.split_once(' ') {
                Some((name, _)) if name == key => format!("{key} invalid\n"),
                _ => format!("{line}\n"),
            })
            .collect();
        assert!(stat.contains(&format!("{key} invalid")), "{key}");
        write_cgroup(
            dir.path(),
            &[
                ("memory.max", "max\n"),
                ("memory.current", "10\n"),
                ("memory.stat", &stat),
                ("memory.events", EVENTS),
            ],
        );
        let state = read_cgroup_memory_state(dir.path()).unwrap();
        let fields = [
            ("file_mapped", state.stat.file_mapped, 5),
            ("file_dirty", state.stat.file_dirty, 6),
            ("file_writeback", state.stat.file_writeback, 7),
            ("active_file", state.stat.active_file, 500),
            ("inactive_file", state.stat.inactive_file, 1500),
        ];
        for (name, value, valid) in fields {
            let expected = (name != key).then_some(valid);
            assert_eq!(value, expected, "{name} with {key} malformed");
        }
        assert_eq!(state.stat.anon, Some(3000), "{key}");
        assert_eq!(state.current_bytes, 10, "{key}");
    }
}

#[test]
fn reclaim_counters_name_each_key_with_its_own_value() {
    let named = CgroupReclaimCounters::parse(STAT).named();
    for (key, value) in named {
        let expected = STAT
            .lines()
            .find_map(|line| line.strip_prefix(key)?.strip_prefix(' '))
            .map(|value| value.parse::<u64>().unwrap());
        assert_eq!(value, expected, "{key}");
        assert!(value.is_some(), "{key} is in STAT");
    }
}
