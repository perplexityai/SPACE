use super::*;
use std::io::Write as _;
use std::sync::Mutex;

/// node-manager refreshes the cached measurement on this cadence.
const CACHE_REFRESH_CADENCE: Duration = Duration::from_secs(10);

fn config() -> CacheDiskAdmissionConfig {
    CacheDiskAdmissionConfig {
        enabled: true,
        min_available_fraction: 0.05,
        warning_available_fraction: 0.10,
        min_available_bytes: 30,
        allocation_reservation_bytes: 10,
    }
}

fn measurement(available: u64, total: u64) -> CacheDiskMeasurement {
    CacheDiskMeasurement {
        status: DiskStatus {
            total_bytes: total,
            free_bytes: available,
            available_bytes: available,
        },
        btrfs: Some(FilesystemUsage {
            device_unallocated_bytes: 10 * GIB,
            metadata_total_bytes: 2 * GIB,
            metadata_used_bytes: GIB,
            data_total_bytes: 100 * GIB,
            data_used_bytes: 90 * GIB,
        }),
    }
}

#[test]
fn effective_available_below_absolute_floor_is_full() {
    let decision = evaluate_cache_disk_measurement(config(), measurement(29, 1_000), 0);

    assert_eq!(decision.state, CacheDiskAdmissionState::Full);
    assert_eq!(
        decision.reason,
        CacheDiskAdmissionReason::DiskAvailableBelowThreshold
    );
}

#[test]
fn pending_reservations_subtract_from_available_bytes() {
    let decision = evaluate_cache_disk_measurement(config(), measurement(39, 1_000), 10);

    assert_eq!(decision.state, CacheDiskAdmissionState::Full);
    assert_eq!(decision.effective_available_bytes, 29);
}

#[test]
fn scheduling_effect_is_the_single_admission_policy_mapping() {
    let open = evaluate_cache_disk_measurement(config(), measurement(500, 1_000), 0);
    let warning = evaluate_cache_disk_measurement(config(), measurement(75, 1_000), 0);
    let full = evaluate_cache_disk_measurement(config(), measurement(29, 1_000), 0);
    let unavailable = CacheDiskAdmissionDecision {
        state: CacheDiskAdmissionState::Unavailable,
        reason: CacheDiskAdmissionReason::DiskUnknownStale,
        detail: "probe failed".to_string(),
        measurement: None,
        effective_available_bytes: 0,
        pending_reservation_bytes: 0,
        volume_unwritten_bytes: 0,
        unreadable_volume_bytes: 0,
        unreadable_volumes_only: false,
        unreadable_volume_entries: 0,
        volumes_unknown: false,
        listed_available_bytes: None,
        hard_floor_bytes: 0,
        offer_line_bytes: 0,
        stale_measurement: true,
    };

    assert_eq!(open.scheduling_effect(), CacheDiskSchedulingEffect::Open);
    assert_eq!(
        warning.scheduling_effect(),
        CacheDiskSchedulingEffect::WarnOnly
    );
    assert_eq!(full.scheduling_effect(), CacheDiskSchedulingEffect::Full);
    assert_eq!(
        unavailable.scheduling_effect(),
        CacheDiskSchedulingEffect::Unavailable
    );
    // (decision, admits a new sandbox, admits a standard allocation). A new
    // placement stops at Warning; a sandbox whose disk is already here keeps
    // going until the hard floor, because its local copy may be the only one.
    for (decision, new_sandbox, standard) in [
        (&open, true, true),
        (&warning, false, true),
        (&full, false, false),
        (&unavailable, false, false),
    ] {
        assert_eq!(
            decision.admits(CacheDiskAllocationClass::NewSandbox),
            new_sandbox,
            "{:?} new sandbox",
            decision.state
        );
        assert_eq!(
            decision.admits(CacheDiskAllocationClass::Standard),
            standard,
            "{:?} standard",
            decision.state
        );
        assert_eq!(decision.allows_new_allocation(), standard);
    }
}

#[test]
fn cached_evaluation_uses_last_measurement_without_refreshing() {
    let monitor = monitor_over(Path::new("/nonexistent"));
    monitor
        .refresh_with(CacheDiskRefreshKind::Periodic, Instant::now, || {
            Ok(measurement(500, 1_000))
        })
        .unwrap();

    let decision = monitor.evaluate_cached(config(), 490);

    assert_eq!(decision.state, CacheDiskAdmissionState::Full);
    assert_eq!(decision.effective_available_bytes, 10);
}

#[derive(Clone, Copy, Debug)]
enum ProbeFailure {
    Statvfs,
    /// statvfs read 300 available bytes, then the btrfs probe failed.
    BtrfsAfterFreshStatvfs,
}

#[derive(Clone, Copy, Debug)]
enum PreviousMeasurement {
    None,
    StatvfsOnly,
    WithBtrfs,
}

#[derive(Debug, PartialEq)]
enum Published {
    Nothing,
    Previous,
    FreshStatvfsWithPreviousBtrfs,
}

/// What a failed refresh leaves cached, for every refresh kind, probe failure
/// and earlier measurement.
#[test]
fn failed_refresh_publication_covers_every_kind_failure_and_previous_state() {
    use CacheDiskRefreshKind::{AfterAllocation, Periodic};
    use PreviousMeasurement as Prev;
    use ProbeFailure::{BtrfsAfterFreshStatvfs, Statvfs};

    fn expected(
        kind: CacheDiskRefreshKind,
        failure: ProbeFailure,
        previous: PreviousMeasurement,
    ) -> Published {
        match (kind, failure, previous) {
            (Periodic, Statvfs, Prev::None) => Published::Nothing,
            (Periodic, Statvfs, Prev::StatvfsOnly) => Published::Previous,
            (Periodic, Statvfs, Prev::WithBtrfs) => Published::Previous,
            (Periodic, BtrfsAfterFreshStatvfs, Prev::None) => Published::Nothing,
            (Periodic, BtrfsAfterFreshStatvfs, Prev::StatvfsOnly) => Published::Previous,
            (Periodic, BtrfsAfterFreshStatvfs, Prev::WithBtrfs) => {
                Published::FreshStatvfsWithPreviousBtrfs
            }
            (AfterAllocation, Statvfs, Prev::None) => Published::Nothing,
            (AfterAllocation, Statvfs, Prev::StatvfsOnly) => Published::Nothing,
            (AfterAllocation, Statvfs, Prev::WithBtrfs) => Published::Nothing,
            (AfterAllocation, BtrfsAfterFreshStatvfs, Prev::None) => Published::Nothing,
            (AfterAllocation, BtrfsAfterFreshStatvfs, Prev::StatvfsOnly) => Published::Nothing,
            (AfterAllocation, BtrfsAfterFreshStatvfs, Prev::WithBtrfs) => {
                Published::FreshStatvfsWithPreviousBtrfs
            }
        }
    }

    let t0 = Instant::now();
    let refreshed_at = t0 + CACHE_REFRESH_CADENCE;
    let with_btrfs = measurement(500, 1_000);
    let statvfs_only = CacheDiskMeasurement {
        btrfs: None,
        ..with_btrfs
    };
    let fresh_status = measurement(300, 1_000).status;
    for kind in [Periodic, AfterAllocation] {
        for failure in [Statvfs, BtrfsAfterFreshStatvfs] {
            for previous_state in [Prev::None, Prev::StatvfsOnly, Prev::WithBtrfs] {
                let case = format!("{kind:?} / {failure:?} / previous {previous_state:?}");
                let previous = match previous_state {
                    Prev::None => None,
                    Prev::StatvfsOnly => Some(statvfs_only),
                    Prev::WithBtrfs => Some(with_btrfs),
                };
                let monitor = monitor_over(Path::new("/nonexistent"));
                if let Some(previous) = previous {
                    monitor
                        .refresh_with(Periodic, || t0, || Ok(previous))
                        .unwrap();
                }
                let error = match failure {
                    Statvfs => CacheDiskProbeError::Statvfs,
                    BtrfsAfterFreshStatvfs => CacheDiskProbeError::Btrfs {
                        status: fresh_status,
                        detail: "timed out".to_string(),
                    },
                };
                monitor
                    .refresh_with(kind, || refreshed_at, || Err(error))
                    .unwrap_err();

                let cached = monitor
                    .cached_measurement()
                    .map(|cached| (cached.measured_at, cached.measurement));
                let published = match cached {
                    None => Published::Nothing,
                    Some((at, m)) if at == t0 && Some(m) == previous => Published::Previous,
                    Some((at, m))
                        if at == t0
                            && m == CacheDiskMeasurement {
                                status: fresh_status,
                                btrfs: with_btrfs.btrfs,
                            } =>
                    {
                        Published::FreshStatvfsWithPreviousBtrfs
                    }
                    Some(other) => panic!("{case}: unexpected publication {other:?}"),
                };
                assert_eq!(published, expected(kind, failure, previous_state), "{case}");
            }
        }
    }
}

#[test]
fn consecutive_failed_periodic_refreshes_close_admission_at_the_ttl() {
    // The refresh loop sleeps one cadence after each refresh finishes, and a
    // btrfs probe that times out takes its 2 s timeout, so consecutive timed-out
    // refreshes start this far apart. Each one stamps its probe's start. A
    // statvfs failure returns before the btrfs probe runs, so real ones start
    // about one cadence apart; that case reuses the btrfs timing.
    const TIMED_OUT_PROBE: Duration = Duration::from_secs(2);
    // Written out rather than taken from `DEFAULT_MEASUREMENT_TTL`, so a change
    // to the constant fails here as well as a change to the check.
    let ttl = Duration::from_secs(30);
    let probe_period = CACHE_REFRESH_CADENCE + TIMED_OUT_PROBE;
    let t0 = Instant::now();
    type Failure = fn() -> CacheDiskProbeError;
    let failures: [(&str, Failure); 2] = [
        ("statvfs", || CacheDiskProbeError::Statvfs),
        ("btrfs", || CacheDiskProbeError::Btrfs {
            status: measurement(400, 1_000).status,
            detail: "timed out".to_string(),
        }),
    ];
    for (case, error) in failures {
        let monitor = monitor_over(Path::new("/nonexistent"));
        monitor
            .refresh_with(
                CacheDiskRefreshKind::Periodic,
                || t0,
                || Ok(measurement(500, 1_000)),
            )
            .unwrap();
        for failure in 1..=2 {
            let started_at = t0 + probe_period * failure;
            monitor
                .refresh_with(
                    CacheDiskRefreshKind::Periodic,
                    || started_at,
                    || Err(error()),
                )
                .unwrap_err();
            let decision = monitor.evaluate_cached_at(started_at + TIMED_OUT_PROBE, config(), 0);
            assert!(
                decision.allows_new_allocation(),
                "{case}: failure {failure} closed admission: {}",
                decision.detail
            );
        }

        let decision = monitor.evaluate_cached_at(t0 + ttl, config(), 0);
        assert!(
            decision.allows_new_allocation(),
            "{case}: admission closed at the TTL: {}",
            decision.detail
        );
        let decision = monitor.evaluate_cached_at(t0 + ttl + Duration::from_millis(1), config(), 0);
        assert_eq!(
            decision.state,
            CacheDiskAdmissionState::Unavailable,
            "{case}: admission still open just past the TTL"
        );
        assert_eq!(decision.reason, CacheDiskAdmissionReason::DiskUnknownStale);

        let decision = monitor.evaluate_cached_at(t0 + probe_period * 3, config(), 0);
        assert_eq!(
            decision.state,
            CacheDiskAdmissionState::Unavailable,
            "{case}: admission still open when the third refresh starts"
        );
        assert_eq!(decision.reason, CacheDiskAdmissionReason::DiskUnknownStale);
    }
}

#[test]
fn cached_evaluation_without_measurement_is_unavailable() {
    let monitor = monitor_over(Path::new("/nonexistent"));

    let decision = monitor.evaluate_cached(config(), 0);

    assert_eq!(decision.state, CacheDiskAdmissionState::Unavailable);
    assert_eq!(decision.reason, CacheDiskAdmissionReason::DiskUnknownStale);
}

#[test]
fn refresh_serializes_probe_and_publication() {
    use std::sync::{Arc, Barrier, mpsc};

    let monitor = monitor_over(Path::new("/nonexistent"));
    let started = Arc::new(Barrier::new(2));
    let (release, wait) = mpsc::channel();
    let (entered, observed) = mpsc::channel();
    std::thread::scope(|scope| {
        let first_started = Arc::clone(&started);
        let monitor = &monitor;
        scope.spawn(move || {
            monitor
                .refresh_with(CacheDiskRefreshKind::Periodic, Instant::now, || {
                    first_started.wait();
                    wait.recv_timeout(Duration::from_secs(5)).unwrap();
                    Ok(measurement(500, 1_000))
                })
                .unwrap();
        });
        started.wait();
        scope.spawn(|| {
            monitor
                .refresh_with(CacheDiskRefreshKind::Periodic, Instant::now, || {
                    entered.send(()).unwrap();
                    Ok(measurement(100, 1_000))
                })
                .unwrap();
        });
        let premature = observed.recv_timeout(Duration::from_millis(50));
        release.send(()).unwrap();
        assert!(
            premature.is_err(),
            "second probe ran before the first published"
        );
    });
    assert_eq!(
        monitor
            .evaluate_cached(config(), 0)
            .effective_available_bytes,
        100
    );
}

#[test]
fn non_btrfs_usage_errors_are_statvfs_only() {
    let missing_cli = BtrfsError::SpawnBtrfs(std::io::Error::from(std::io::ErrorKind::NotFound));
    assert!(is_non_btrfs_usage_error(&missing_cli));

    let spawn_denied =
        BtrfsError::SpawnBtrfs(std::io::Error::from(std::io::ErrorKind::PermissionDenied));
    assert!(!is_non_btrfs_usage_error(&spawn_denied));

    let not_btrfs = BtrfsError::CliFailed {
        op: "filesystem usage --raw",
        path: Path::new("/space/cache").to_path_buf(),
        stderr: "ERROR: not a btrfs filesystem".to_string(),
    };
    assert!(is_non_btrfs_usage_error(&not_btrfs));

    let parse_failure = BtrfsError::ParseFilesystemUsage {
        path: Path::new("/space/cache").to_path_buf(),
        detail: "missing field".to_string(),
    };
    assert!(!is_non_btrfs_usage_error(&parse_failure));
}

#[test]
fn non_btrfs_measurement_uses_fraction_floor_without_absolute_floor() {
    let mut m = measurement(10, 1_000);
    m.btrfs = None;

    let decision = evaluate_cache_disk_measurement(
        CacheDiskAdmissionConfig {
            min_available_fraction: 0.05,
            min_available_bytes: 100,
            warning_available_fraction: 0.10,
            allocation_reservation_bytes: 10,
            enabled: true,
        },
        m,
        0,
    );

    assert_eq!(decision.state, CacheDiskAdmissionState::Full);
    assert_eq!(decision.hard_floor_bytes, 50);

    m.status.available_bytes = 60;
    m.status.free_bytes = 60;
    let decision = evaluate_cache_disk_measurement(
        CacheDiskAdmissionConfig {
            min_available_fraction: 0.05,
            min_available_bytes: 100,
            warning_available_fraction: 0.10,
            allocation_reservation_bytes: 10,
            enabled: true,
        },
        m,
        0,
    );

    assert_eq!(decision.state, CacheDiskAdmissionState::Warning);
    assert_eq!(decision.hard_floor_bytes, 50);
}

#[test]
fn default_warning_threshold_is_ten_percent_available() {
    let decision = evaluate_cache_disk_measurement(
        CacheDiskAdmissionConfig {
            min_available_bytes: 0,
            ..CacheDiskAdmissionConfig::default()
        },
        measurement(90, 1_000),
        0,
    );

    assert_eq!(decision.state, CacheDiskAdmissionState::Warning);
    assert_eq!(decision.reason, CacheDiskAdmissionReason::WarningAvailable);
}

#[test]
fn default_hard_stop_threshold_is_five_percent_available() {
    let decision = evaluate_cache_disk_measurement(
        CacheDiskAdmissionConfig {
            min_available_bytes: 0,
            ..CacheDiskAdmissionConfig::default()
        },
        measurement(49, 1_000),
        0,
    );

    assert_eq!(decision.state, CacheDiskAdmissionState::Full);
    assert_eq!(
        decision.reason,
        CacheDiskAdmissionReason::DiskAvailableBelowThreshold
    );
}

#[test]
fn btrfs_metadata_pressure_closes_even_when_statvfs_looks_healthy() {
    let mut m = measurement(500, 1_000);
    m.btrfs = Some(FilesystemUsage {
        device_unallocated_bytes: 4,
        metadata_total_bytes: GIB,
        metadata_used_bytes: GIB - 1,
        data_total_bytes: 100 * GIB,
        data_used_bytes: 90 * GIB,
    });

    let decision = evaluate_cache_disk_measurement(config(), m, 0);

    assert_eq!(decision.state, CacheDiskAdmissionState::Full);
    assert_eq!(
        decision.reason,
        CacheDiskAdmissionReason::BtrfsAllocationPressure
    );
}

#[test]
fn disabled_config_keeps_admission_open() {
    let decision = evaluate_cache_disk_measurement(
        CacheDiskAdmissionConfig {
            enabled: false,
            ..config()
        },
        measurement(0, 1_000),
        100,
    );

    assert_eq!(decision.state, CacheDiskAdmissionState::Ready);
    assert_eq!(decision.reason, CacheDiskAdmissionReason::Disabled);
}

/// The decision as it was made before volume files were counted, written out
/// here so that a change to the rules for a node with no volume fails.
fn without_volumes(
    config: CacheDiskAdmissionConfig,
    measurement: CacheDiskMeasurement,
    pending: u64,
) -> (CacheDiskAdmissionState, CacheDiskAdmissionReason, u64) {
    use CacheDiskAdmissionReason as Reason;
    use CacheDiskAdmissionState as State;
    if !config.enabled {
        return (State::Ready, Reason::Disabled, u64::MAX);
    }
    let total = measurement.status.total_bytes;
    // The test config keeps 5%: a twentieth.
    let fraction_floor = total.div_ceil(20);
    let floor = match measurement.btrfs {
        Some(_) => fraction_floor.max(config.min_available_bytes),
        None => fraction_floor,
    };
    let effective = measurement.status.available_bytes.saturating_sub(pending);
    let pressure = measurement.btrfs.is_some_and(|btrfs| {
        btrfs.metadata_available_bytes() < 512 * 1024 * 1024
            && btrfs.device_unallocated_bytes < GIB.min(floor)
    });
    if pressure {
        (State::Full, Reason::BtrfsAllocationPressure, effective)
    } else if effective < floor {
        (State::Full, Reason::DiskAvailableBelowThreshold, effective)
    } else if measurement.status.available_fraction() < config.warning_available_fraction {
        (State::Warning, Reason::WarningAvailable, effective)
    } else {
        (State::Ready, Reason::Open, effective)
    }
}

/// A monitor that lists `root` for volume files.
fn monitor_over(root: &Path) -> CacheDiskAdmissionMonitor {
    CacheDiskAdmissionMonitor::new(root.to_path_buf())
}

fn refresh(
    monitor: &CacheDiskAdmissionMonitor,
    kind: CacheDiskRefreshKind,
    measurement: CacheDiskMeasurement,
) -> CacheDiskAdmissionDecision {
    list_with_free(monitor, measurement);
    monitor
        .refresh_with(kind, Instant::now, || Ok(measurement))
        .unwrap();
    monitor.evaluate_cached(config(), 0)
}

/// Lists the volumes and publishes them with `measurement`'s free space.
fn list_with_free(monitor: &CacheDiskAdmissionMonitor, measurement: CacheDiskMeasurement) {
    monitor.refresh_volume_files_then(|| Ok(measurement), |_| {});
}

/// A volume file of `len` bytes with nothing written.
fn sparse_volume(root: &Path, name: &str, len: u64) {
    std::fs::create_dir(root.join(name)).unwrap();
    std::fs::File::create(root.join(name).join("disk.img"))
        .unwrap()
        .set_len(len)
        .unwrap();
}

#[test]
fn a_node_with_no_volume_file_decides_as_before() {
    let no_root = tempfile::tempdir().unwrap();
    let empty = tempfile::tempdir().unwrap();
    // Directories that hold no volume file, and a stray file.
    let no_file = tempfile::tempdir().unwrap();
    std::fs::create_dir(no_file.path().join(".kept")).unwrap();
    std::fs::create_dir(no_file.path().join("volume-being-made")).unwrap();
    std::fs::write(no_file.path().join("stray"), b"x").unwrap();
    let monitors = [
        monitor_over(&no_root.path().join("absent")),
        monitor_over(empty.path()),
        monitor_over(no_file.path()),
    ];

    let amounts = [0, 1, 29, 30, 31, 49, 50, 99, 100, 101, 500, 999, 1_000];
    let mut cases = 0_u32;
    for total in [0, 100, 600, 1_000, 100_000] {
        for available in amounts {
            for with_btrfs in [true, false] {
                let mut sample = measurement(available, total);
                if !with_btrfs {
                    sample.btrfs = None;
                }
                for monitor in &monitors {
                    refresh(monitor, CacheDiskRefreshKind::Periodic, sample);
                }
                for pending in amounts {
                    for enabled in [true, false] {
                        let config = CacheDiskAdmissionConfig {
                            enabled,
                            ..config()
                        };
                        let expected = without_volumes(config, sample, pending);
                        let mut decisions =
                            vec![evaluate_cache_disk_measurement(config, sample, pending)];
                        decisions.extend(
                            monitors
                                .iter()
                                .map(|monitor| monitor.evaluate_cached(config, pending)),
                        );
                        for decision in decisions {
                            assert_eq!(
                                (
                                    decision.state,
                                    decision.reason,
                                    decision.effective_available_bytes
                                ),
                                expected,
                                "{sample:?} pending {pending} enabled {enabled}"
                            );
                            assert_eq!(decision.volume_unwritten_bytes, 0);
                            assert_eq!(
                                decision.admits(CacheDiskAllocationClass::NewSandbox),
                                expected.0 == CacheDiskAdmissionState::Ready
                            );
                            cases += 1;
                        }
                    }
                }
            }
        }
    }
    assert_eq!(cases, 5 * 13 * 2 * 13 * 2 * 4);
}

fn admitted(decision: &CacheDiskAdmissionDecision) -> [bool; 3] {
    use CacheDiskAllocationClass::{NewSandbox, Standard, VolumeAttach};
    [NewSandbox, Standard, VolumeAttach].map(|class| decision.admits(class))
}

#[test]
fn volume_bytes_refuse_new_work_and_leave_the_state_of_real_space() {
    let root = tempfile::tempdir().unwrap();
    let monitor = monitor_over(root.path());
    let node = measurement(500 * GIB, 1024 * GIB);
    let config = CacheDiskAdmissionConfig {
        min_available_bytes: 50 * GIB,
        ..config()
    };
    let decide = || {
        refresh(&monitor, CacheDiskRefreshKind::Periodic, node);
        monitor.evaluate_cached(config, 0)
    };
    // The floor is 51.2 GiB: 60 GiB beside the volume admits a sandbox, but not
    // a volume, which must leave 102.4 GiB. The warning band does not look at
    // volumes.
    sparse_volume(root.path(), "a", 440 * GIB);
    let decision = decide();
    assert_eq!(admitted(&decision), [true, true, false]);
    assert_eq!(decision.state, CacheDiskAdmissionState::Ready);

    sparse_volume(root.path(), "b", 72 * GIB);
    let decision = decide();
    assert_eq!(decision.volume_unwritten_bytes, 512 * GIB);
    assert_eq!(admitted(&decision), [false, true, false]);
    assert_eq!(decision.state, CacheDiskAdmissionState::Ready);
    assert_eq!(decision.reason, CacheDiskAdmissionReason::Open);
    assert_eq!(decision.effective_available_bytes, 500 * GIB);
}

#[test]
fn only_the_blocks_not_yet_allocated_are_counted() {
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir(root.path().join("a")).unwrap();
    let mut file = std::fs::File::create(root.path().join("a").join("disk.img")).unwrap();
    file.write_all(&vec![7_u8; 4 * 1024 * 1024]).unwrap();
    file.set_len(GIB).unwrap();
    file.sync_all().unwrap();

    let decision = refresh(
        &monitor_over(root.path()),
        CacheDiskRefreshKind::Periodic,
        measurement(500 * GIB, 1024 * GIB),
    );

    // A file system may allocate a little more than was written.
    let counted = decision.volume_unwritten_bytes;
    let mib = 1024 * 1024;
    assert!(
        (GIB - 8 * mib..=GIB - 4 * mib).contains(&counted),
        "{counted}"
    );
}

#[test]
fn a_volume_that_cannot_be_read_counts_the_largest_size_and_is_counted() {
    let largest = 512 * GIB;
    let node = measurement(500 * GIB, 1024 * GIB);
    let counted = |root: &Path| {
        let decision = refresh(&monitor_over(root), CacheDiskRefreshKind::Periodic, node);
        (
            decision.volume_unwritten_bytes,
            decision.unreadable_volume_entries,
        )
    };

    // Not even the length can be read: a link that leads back to itself.
    let looped = tempfile::tempdir().unwrap();
    std::os::unix::fs::symlink("a", looped.path().join("a")).unwrap();
    assert_eq!(counted(looped.path()), (largest, 1));

    let not_a_file = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(not_a_file.path().join("a").join("disk.img")).unwrap();
    std::fs::create_dir_all(not_a_file.path().join("b").join("disk.img")).unwrap();
    sparse_volume(not_a_file.path(), "c", GIB);
    assert_eq!(counted(not_a_file.path()), (2 * largest + GIB, 2));

    // The root itself cannot be listed.
    let parent = tempfile::tempdir().unwrap();
    std::fs::write(parent.path().join("files"), b"x").unwrap();
    assert_eq!(counted(&parent.path().join("files")), (0, 1));
}

#[test]
fn a_root_that_stops_being_listable_keeps_the_larger_count() {
    let parent = tempfile::tempdir().unwrap();
    let root = parent.path().join("files");
    std::fs::create_dir(&root).unwrap();
    sparse_volume(&root, "a", 512 * GIB);
    sparse_volume(&root, "b", 512 * GIB);
    let monitor = monitor_over(&root);
    let node = measurement(500 * GIB, 1024 * GIB);
    refresh(&monitor, CacheDiskRefreshKind::Periodic, node);

    std::fs::remove_dir_all(&root).unwrap();
    std::fs::write(&root, b"x").unwrap();

    let decision = refresh(&monitor, CacheDiskRefreshKind::Periodic, node);
    assert_eq!(decision.volume_unwritten_bytes, 1024 * GIB);
    assert_eq!(decision.unreadable_volume_entries, 1);
}

#[test]
fn an_unlistable_root_keeps_the_last_known_count_and_is_unknown() {
    let parent = tempfile::tempdir().unwrap();
    let root = parent.path().join("files");
    std::fs::create_dir(&root).unwrap();
    sparse_volume(&root, "a", GIB);
    let monitor = monitor_over(&root);
    let node = measurement(500 * GIB, 1024 * GIB);
    let decision = refresh(&monitor, CacheDiskRefreshKind::Periodic, node);
    assert_eq!(decision.volume_unwritten_bytes, GIB);

    std::fs::remove_dir_all(&root).unwrap();
    std::fs::write(&root, b"x").unwrap();

    let decision = refresh(&monitor, CacheDiskRefreshKind::Periodic, node);
    assert_eq!(decision.volume_unwritten_bytes, GIB);
    assert_eq!(decision.unreadable_volume_entries, 1);
    assert_eq!(admitted(&decision), [true, true, false]);
}

/// A listing that never returns must not stop the disk probe, age its
/// measurement, or change what the node does for a sandbox it already holds.
#[test]
fn a_stalled_volume_listing_leaves_the_disk_measurement_alone() {
    let root = tempfile::tempdir().unwrap();
    let monitor = std::sync::Arc::new(monitor_over(root.path()));
    let (entered, has_entered) = std::sync::mpsc::channel();
    let (finish, may_finish) = std::sync::mpsc::channel::<()>();
    let stalled = std::thread::spawn({
        let monitor = std::sync::Arc::clone(&monitor);
        move || {
            monitor.refresh_volume_files_with(
                |_, listed| {
                    entered.send(()).unwrap();
                    may_finish.recv().unwrap();
                    listed.clone()
                },
                || Ok(measurement(500 * GIB, 1024 * GIB)),
                |_| {},
            );
        }
    });
    has_entered.recv().unwrap();

    let (probed, has_probed) = std::sync::mpsc::channel();
    let start = Instant::now();
    let later = start + 2 * DEFAULT_MEASUREMENT_TTL;
    let prober = std::thread::spawn({
        let monitor = std::sync::Arc::clone(&monitor);
        move || {
            for at in [start, later] {
                monitor
                    .refresh_with(
                        CacheDiskRefreshKind::Periodic,
                        move || at,
                        || Ok(measurement(500 * GIB, 1024 * GIB)),
                    )
                    .unwrap();
            }
            probed.send(()).unwrap();
        }
    });
    has_probed
        .recv_timeout(Duration::from_secs(10))
        .expect("the probe waited for the volume listing");

    let decision = monitor.evaluate_cached_at(later, config(), 0);
    assert_eq!(decision.state, CacheDiskAdmissionState::Ready);
    // Nothing has been listed yet, so the volumes are unknown: no new volume.
    assert_eq!(decision.unreadable_volume_entries, 1);
    assert_eq!(admitted(&decision), [true, true, false]);

    finish.send(()).unwrap();
    stalled.join().unwrap();
    prober.join().unwrap();
}

/// Two listings overlap and the older one ends last: the newer result stays.
#[test]
fn an_older_listing_that_ends_last_does_not_replace_a_newer_one() {
    let listing = |unwritten_bytes| volumes::VolumeFiles {
        unwritten_bytes,
        unreadable_entries: 0,
        ..volumes::VolumeFiles::default()
    };
    let root = tempfile::tempdir().unwrap();
    let monitor = std::sync::Arc::new(monitor_over(root.path()));
    let (entered, has_entered) = std::sync::mpsc::channel();
    let (finish, may_finish) = std::sync::mpsc::channel::<()>();
    let older = std::thread::spawn({
        let monitor = std::sync::Arc::clone(&monitor);
        let listed = listing(GIB);
        move || {
            monitor.refresh_volume_files_with(
                |_, _| {
                    entered.send(()).unwrap();
                    may_finish.recv().unwrap();
                    listed
                },
                || Ok(small_disk()),
                |_| {},
            );
        }
    });
    has_entered.recv().unwrap();
    let (done, is_done) = std::sync::mpsc::channel();
    let newer = std::thread::spawn({
        let monitor = std::sync::Arc::clone(&monitor);
        let listed = listing(2 * GIB);
        move || {
            monitor.refresh_volume_files_with(|_, _| listed, || Ok(small_disk()), |_| {});
            let _ = done.send(());
        }
    });
    // It must wait for the older one. Without the lock it publishes here, and
    // the older one then writes over it.
    let _ = is_done.recv_timeout(Duration::from_secs(1));
    finish.send(()).unwrap();
    older.join().unwrap();
    newer.join().unwrap();
    assert_eq!(*monitor.volumes.lock().unwrap(), listing(2 * GIB));
}

#[test]
fn a_failed_disk_probe_keeps_what_the_volumes_last_listed() {
    let root = tempfile::tempdir().unwrap();
    let monitor = monitor_over(root.path());
    refresh(
        &monitor,
        CacheDiskRefreshKind::Periodic,
        measurement(500 * GIB, 1024 * GIB),
    );
    sparse_volume(root.path(), "a", GIB);
    list_with_free(&monitor, measurement(500 * GIB, 1024 * GIB));

    monitor
        .refresh_with(CacheDiskRefreshKind::Periodic, Instant::now, || {
            Err(CacheDiskProbeError::Statvfs)
        })
        .unwrap_err();

    assert_eq!(
        monitor.evaluate_cached(config(), 0).volume_unwritten_bytes,
        GIB
    );
}

/// A disk too small to hold one volume of the largest size beside its floor, so
/// that volumes counted as unknown refuse what main admits.
fn small_disk() -> CacheDiskMeasurement {
    measurement(100 * GIB, 200 * GIB)
}

#[test]
fn a_node_with_no_volume_folder_decides_as_main_from_its_first_answer() {
    let parent = tempfile::tempdir().unwrap();
    let empty = tempfile::tempdir().unwrap();
    for root in [parent.path().join("absent"), empty.path().to_path_buf()] {
        let monitor = Arc::new(monitor_over(&root));
        monitor
            .refresh_first_with(
                Duration::from_secs(10),
                |root, previous| {
                    // Long enough that a probe that does not wait answers first.
                    std::thread::sleep(Duration::from_millis(200));
                    volumes::list_volume_files(root, previous)
                },
                || Ok(small_disk()),
            )
            .unwrap();

        let decision = monitor.evaluate_cached(config(), 0);
        let main = evaluate_cache_disk_measurement(config(), small_disk(), 0);
        assert_eq!(format!("{decision:?}"), format!("{main:?}"), "{root:?}");
        assert_eq!(admitted(&decision), [true, true, true], "{root:?}");
    }
}

#[test]
fn a_hanging_first_listing_counts_unknown_and_the_measurement_still_comes() {
    let root = tempfile::tempdir().unwrap();
    let monitor = Arc::new(monitor_over(root.path()));
    let (finish, may_finish) = std::sync::mpsc::channel::<()>();
    let (refreshed, has_refreshed) = std::sync::mpsc::channel();
    let first = std::thread::spawn({
        let monitor = Arc::clone(&monitor);
        move || {
            let result = monitor.refresh_first_with(
                Duration::from_millis(50),
                move |_, previous| {
                    may_finish.recv().unwrap();
                    previous.clone()
                },
                || Ok(small_disk()),
            );
            refreshed.send(result.is_ok()).unwrap();
        }
    });
    assert_eq!(
        has_refreshed.recv_timeout(Duration::from_secs(10)),
        Ok(true),
        "the first measurement waited for the listing"
    );

    let decision = monitor.evaluate_cached(config(), 0);
    assert_eq!(decision.state, CacheDiskAdmissionState::Ready);
    assert_eq!(decision.unreadable_volume_entries, 1);
    assert_eq!(admitted(&decision), [true, true, false]);

    finish.send(()).unwrap();
    first.join().unwrap();
}

/// A layered volume of `size_bytes` whose record names two write files.
fn layered_volume(root: &Path, name: &str, size_bytes: u64) -> PathBuf {
    let volume = root.join(name);
    std::fs::create_dir(&volume).unwrap();
    write_record(
        &volume,
        &format!(
            r#"{{"version":1,"size_bytes":{size_bytes},"phase":"serving","write":{{"id":"w","data":"d","index":"i"}},"later":[1]}}"#
        ),
    );
    volume
}

fn write_record(volume: &Path, text: &str) {
    std::fs::write(volume.join("server.json"), text).unwrap();
}

/// Writes `len` bytes to `path` and answers what is allocated for them.
fn written_file(path: &Path, len: usize) -> u64 {
    let mut file = std::fs::File::create(path).unwrap();
    file.write_all(&vec![1; len]).unwrap();
    file.sync_all().unwrap();
    std::os::unix::fs::MetadataExt::blocks(&file.metadata().unwrap()) * 512
}

fn counted_layered(files: &Path, layered: &Path) -> (u64, u64) {
    let monitor = monitor_over(files).with_layered_volume_root(layered.to_path_buf());
    let node = measurement(500 * GIB, 1024 * GIB);
    let decision = refresh(&monitor, CacheDiskRefreshKind::Periodic, node);
    (
        decision.volume_unwritten_bytes,
        decision.unreadable_volume_entries,
    )
}

#[test]
fn a_layered_volume_counts_its_bound_less_what_its_write_files_hold() {
    const KIB: u64 = 1024;
    let none = tempfile::tempdir().unwrap();
    let files = none.path().join("files");
    let root = tempfile::tempdir().unwrap();
    // 100 GiB may take 106.25 GiB and 20 KiB.
    let bound = 106 * GIB + GIB / 4 + 20 * KIB;
    let volume = layered_volume(root.path(), "a", 100 * GIB);
    // Neither write file is made yet.
    assert_eq!(counted_layered(&files, root.path()), (bound, 0));

    let data = written_file(&volume.join("d"), 1 << 20);
    let index = written_file(&volume.join("i"), 8192);
    assert!(data >= 1 << 20 && index >= 8192);
    assert_eq!(
        counted_layered(&files, root.path()),
        (bound - data - index, 0)
    );

    // Files past the bound count nothing, not less than the other volumes.
    let past = layered_volume(root.path(), "b", 4 * KIB);
    written_file(&past.join("d"), 1 << 20);
    sparse_volume(none.path(), "plain", GIB);
    assert_eq!(
        counted_layered(none.path(), root.path()),
        (bound - data - index + GIB, 0)
    );
}

#[test]
fn a_layered_volume_that_cannot_be_read_counts_no_less_than_the_largest_one() {
    let none = tempfile::tempdir().unwrap();
    let files = none.path().join("files");
    let largest = 544 * GIB + 20 * 1024;
    let known = tempfile::tempdir().unwrap();
    layered_volume(known.path(), "a", 512 * GIB);
    assert_eq!(counted_layered(&files, known.path()), (largest, 0));

    let record = |size: &str, data: &str| {
        format!(r#"{{"version":1,{size}"write":{{"data":{data},"index":"i"}}}}"#)
    };
    let size = r#""size_bytes":4096,"#;
    for text in [
        "not a record".to_string(),
        record("", r#""d""#),
        record(r#""size_bytes":0,"#, r#""d""#),
        record(r#""size_bytes":"4096","#, r#""d""#),
        record(size, "null"),
        record(size, r#""""#),
        record(size, r#""..""#),
        record(size, r#""../d""#),
        record(size, r#""/dev/null""#),
        record(size, r#""sub""#),
        format!("{}{}", record(size, r#""d""#), " ".repeat((1 << 20) + 1)),
    ] {
        let root = tempfile::tempdir().unwrap();
        let volume = root.path().join("a");
        std::fs::create_dir_all(volume.join("sub")).unwrap();
        write_record(&volume, &text);
        let start: String = text.chars().take(100).collect();
        assert_eq!(
            counted_layered(&files, root.path()),
            (largest, 1),
            "{start}"
        );
    }

    // The record is no file, and the root itself cannot be listed.
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(root.path().join("a").join("server.json")).unwrap();
    assert_eq!(counted_layered(&files, root.path()), (largest, 1));
    let parent = tempfile::tempdir().unwrap();
    std::fs::write(parent.path().join("layers"), b"x").unwrap();
    let no_directory = parent.path().join("layers");
    // Unknown: nothing of it is summed, and it is counted as one entry.
    assert_eq!(counted_layered(&files, &no_directory), (0, 1));
}

#[test]
fn a_layered_volume_is_not_read_through_a_link() {
    use std::os::unix::fs::symlink;
    let elsewhere = tempfile::tempdir().unwrap();
    let good = layered_volume(elsewhere.path(), "good", 4096);
    written_file(&good.join("d"), 4096);

    type Make = fn(&Path, &Path);
    let cases: [(&str, Make); 5] = [
        ("the volume entry", |volume, good| {
            symlink(good, volume).unwrap();
        }),
        ("the record", |volume, good| {
            std::fs::create_dir(volume).unwrap();
            symlink(good.join("server.json"), volume.join("server.json")).unwrap();
        }),
        ("a write file", |volume, good| {
            layered_volume(volume.parent().unwrap(), "a", 4096);
            symlink(good.join("d"), volume.join("d")).unwrap();
        }),
        ("a dangling write file", |volume, _| {
            layered_volume(volume.parent().unwrap(), "a", 4096);
            symlink("nowhere", volume.join("i")).unwrap();
        }),
        ("a record that is a pipe", |volume, _| {
            std::fs::create_dir(volume).unwrap();
            let made = std::process::Command::new("mkfifo")
                .arg(volume.join("server.json"))
                .status()
                .unwrap();
            assert!(made.success());
        }),
    ];
    for (case, make) in cases {
        let root = tempfile::tempdir().unwrap();
        make(&root.path().join("a"), &good);
        // On a thread of its own, so that a listing that waits fails the test.
        let (send, listed) = std::sync::mpsc::channel();
        let path = root.path().to_path_buf();
        std::thread::spawn(move || {
            send.send(volumes::list_layered_volumes(&path, &Default::default()))
        });
        let listed = listed.recv_timeout(Duration::from_secs(10)).expect(case);
        assert_eq!(
            (listed.unwritten_bytes, listed.unreadable_entries),
            (544 * GIB + 20 * 1024, 1),
            "{case}"
        );
    }
}

#[test]
fn a_linked_plain_volume_directory_counts_as_unreadable() {
    let elsewhere = tempfile::tempdir().unwrap();
    sparse_volume(elsewhere.path(), "good", GIB);
    let root = tempfile::tempdir().unwrap();
    std::os::unix::fs::symlink(elsewhere.path().join("good"), root.path().join("a")).unwrap();
    let listed = volumes::list_volume_files(root.path(), &Default::default());
    assert_eq!(
        (listed.unwritten_bytes, listed.unreadable_entries),
        (512 * GIB, 1)
    );
}

#[test]
fn unreadable_volumes_of_both_roots_are_counted_together() {
    let plain = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(plain.path().join("plain\none").join("disk.img")).unwrap();
    let layered = tempfile::tempdir().unwrap();
    let volume = layered.path().join("layered\none");
    std::fs::create_dir(&volume).unwrap();
    write_record(&volume, "record-contents");

    // The count, which the gauge reports, takes entries of both roots.
    assert_eq!(
        counted_layered(plain.path(), layered.path()),
        (512 * GIB + 544 * GIB + 20 * 1024, 2)
    );
}

#[test]
fn a_node_with_no_layered_volume_folder_decides_as_main() {
    let parent = tempfile::tempdir().unwrap();
    let empty = tempfile::tempdir().unwrap();
    // A directory without a record yet, and a stray file.
    let bare = tempfile::tempdir().unwrap();
    std::fs::create_dir(bare.path().join("volume-being-made")).unwrap();
    std::fs::write(bare.path().join("stray"), b"x").unwrap();
    let absent = parent.path().join("absent");
    for root in [&absent, empty.path(), bare.path()] {
        let monitor = Arc::new(monitor_over(&absent).with_layered_volume_root(root.to_path_buf()));
        // Before the first listing the volumes are unknown.
        monitor
            .refresh_with(CacheDiskRefreshKind::Periodic, Instant::now, || {
                Ok(small_disk())
            })
            .unwrap();
        let unknown = monitor.evaluate_cached(config(), 0);
        assert_eq!(unknown.unreadable_volume_entries, 1);
        assert_eq!(admitted(&unknown), [true, true, false]);

        monitor
            .refresh_first_with(Duration::from_secs(10), volumes::list_volume_files, || {
                Ok(small_disk())
            })
            .unwrap();
        let decision = monitor.evaluate_cached(config(), 0);
        let main = evaluate_cache_disk_measurement(config(), small_disk(), 0);
        assert_eq!(format!("{decision:?}"), format!("{main:?}"), "{root:?}");
        assert_eq!(admitted(&decision), [true, true, true], "{root:?}");
    }
}

/// 1024 GiB with `free` GiB free; the floor is then 51.2 GiB.
fn large_disk(free: u64) -> CacheDiskMeasurement {
    measurement(free * GIB, 1024 * GIB)
}

fn probe_reads(monitor: &CacheDiskAdmissionMonitor, measurement: CacheDiskMeasurement) {
    monitor
        .refresh_with(CacheDiskRefreshKind::Periodic, Instant::now, || {
            Ok(measurement)
        })
        .unwrap();
}

#[test]
fn free_space_is_read_after_the_listing_and_published_with_it() {
    let root = tempfile::tempdir().unwrap();
    let monitor = monitor_over(root.path());
    let order = Mutex::new(Vec::new());
    monitor.refresh_volume_files_with(
        |_, previous| {
            order.lock().unwrap().push("list");
            previous.clone()
        },
        || {
            order.lock().unwrap().push("probe");
            Ok(large_disk(500))
        },
        |_| {},
    );
    assert_eq!(*order.lock().unwrap(), ["list", "probe"]);
}

#[test]
fn a_smaller_sum_is_not_compared_with_older_free_space() {
    let root = tempfile::tempdir().unwrap();
    sparse_volume(root.path(), "a", 440 * GIB);
    let monitor = monitor_over(root.path());
    list_with_free(&monitor, large_disk(500));

    // The volume takes writes; the next listing gets no free space to go with.
    std::fs::File::options()
        .write(true)
        .open(root.path().join("a").join("disk.img"))
        .unwrap()
        .set_len(340 * GIB)
        .unwrap();
    monitor.refresh_volume_files_then(|| Err(CacheDiskProbeError::Statvfs), |_| {});

    assert_eq!(
        monitor.evaluate_cached(config(), 0).volume_unwritten_bytes,
        440 * GIB
    );
}

#[test]
fn a_later_free_space_reading_only_makes_the_volume_check_stricter() {
    let root = tempfile::tempdir().unwrap();
    sparse_volume(root.path(), "a", 440 * GIB);
    let monitor = monitor_over(root.path());
    let admitted_at = |listed: u64, later: u64, pending: u64| {
        list_with_free(&monitor, large_disk(listed));
        probe_reads(&monitor, large_disk(later));
        admitted(&monitor.evaluate_cached(config(), pending * GIB))
    };
    assert_eq!(admitted_at(500, 500, 0), [true, true, false]);
    // More free now does not help until a listing has been made beside it.
    assert_eq!(admitted_at(480, 600, 0), [false, true, false]);
    assert_eq!(admitted_at(500, 490, 0), [false, true, false]);
    // Reservations come off the reading beside the listing too.
    assert_eq!(admitted_at(500, 600, 10), [false, true, false]);
}

#[test]
fn unknown_volumes_refuse_a_volume_and_keep_the_last_known_sum() {
    let root = tempfile::tempdir().unwrap();
    sparse_volume(root.path(), "a", GIB);
    let monitor = monitor_over(root.path());
    probe_reads(&monitor, large_disk(500));
    let decide = || monitor.evaluate_cached(config(), 0);
    let cut_short = |unwritten_bytes| {
        monitor.refresh_volume_files_with(
            |_, _| volumes::VolumeFiles {
                unwritten_bytes,
                unlisted: true,
                ..volumes::VolumeFiles::default()
            },
            || Ok(large_disk(500)),
            |_| {},
        );
    };

    // No listing yet.
    assert_eq!(admitted(&decide()), [true, true, false]);
    // A listing cut short, with room beside what it saw and with none.
    cut_short(GIB);
    assert_eq!(admitted(&decide()), [true, true, false]);
    assert_eq!(decide().unreadable_volume_entries, 1);
    cut_short(480 * GIB);
    assert_eq!(admitted(&decide()), [false, true, false]);
    // The full sum returns with the first complete listing.
    list_with_free(&monitor, large_disk(500));
    assert_eq!(admitted(&decide()), [true, true, true]);
    assert_eq!(decide().volume_unwritten_bytes, GIB);
    // A listing without free space beside it still says it could not list.
    std::fs::remove_dir_all(root.path()).unwrap();
    std::fs::write(root.path(), b"x").unwrap();
    monitor.refresh_volume_files_then(|| Err(CacheDiskProbeError::Statvfs), |_| {});
    assert_eq!(admitted(&decide()), [true, true, false]);
    std::fs::remove_file(root.path()).unwrap();
}

#[test]
fn an_unlistable_layered_root_is_unknown() {
    let files = tempfile::tempdir().unwrap();
    let parent = tempfile::tempdir().unwrap();
    let root = parent.path().join("layered");
    std::fs::write(&root, b"x").unwrap();
    let monitor = monitor_over(files.path()).with_layered_volume_root(root);
    list_with_free(&monitor, large_disk(500));
    assert_eq!(
        admitted(&monitor.evaluate_cached(config(), 0)),
        [true, true, false]
    );
}

#[test]
fn an_old_listing_is_unknown_while_the_measurement_stays_fresh() {
    let root = tempfile::tempdir().unwrap();
    sparse_volume(root.path(), "a", GIB);
    let monitor = monitor_over(root.path());
    list_with_free(&monitor, large_disk(500));
    let later = Instant::now() + 2 * DEFAULT_MEASUREMENT_TTL;
    monitor
        .refresh_with(
            CacheDiskRefreshKind::Periodic,
            move || later,
            || Ok(large_disk(500)),
        )
        .unwrap();

    let decision = monitor.evaluate_cached_at(later, config(), 0);

    assert_eq!(decision.state, CacheDiskAdmissionState::Ready);
    assert_eq!(admitted(&decision), [true, true, false]);
    assert_eq!(decision.volume_unwritten_bytes, GIB);
    assert_eq!(decision.unreadable_volume_entries, 1);
}

#[test]
fn a_listing_counts_a_volume_only_once_it_is_published_with_free_space() {
    let root = tempfile::tempdir().unwrap();
    sparse_volume(root.path(), "a", GIB);
    let monitor = monitor_over(root.path());
    let counted = |probe: Result<CacheDiskMeasurement, CacheDiskProbeError>, name: &str| {
        let mut counted = false;
        monitor.refresh_volume_files_then(
            || probe,
            |volumes| counted = volumes.contains(&VolumeEntry::Plain(name.into())),
        );
        counted
    };
    assert!(counted(Ok(large_disk(500)), "a"));
    assert!(!counted(Ok(large_disk(500)), "b"));
    assert!(!counted(Err(CacheDiskProbeError::Statvfs), "a"));
}

#[test]
fn a_write_file_that_cannot_be_looked_at_is_not_taken_for_one_not_made() {
    let none = tempfile::tempdir().unwrap();
    let files = none.path().join("files");
    let root = tempfile::tempdir().unwrap();
    let volume = layered_volume(root.path(), "a", 4096);
    // Longer than a file name may be, so the look fails with another error.
    let name = "d".repeat(300);
    write_record(
        &volume,
        &format!(r#"{{"size_bytes":4096,"write":{{"data":"{name}","index":"i"}}}}"#),
    );
    assert_eq!(
        counted_layered(&files, root.path()),
        (544 * GIB + 20 * 1024, 1)
    );
}

#[test]
fn a_record_of_the_largest_readable_size_is_read() {
    let none = tempfile::tempdir().unwrap();
    let files = none.path().join("files");
    let root = tempfile::tempdir().unwrap();
    let volume = layered_volume(root.path(), "a", 4096);
    let record = std::fs::read_to_string(volume.join("server.json")).unwrap();
    write_record(
        &volume,
        &format!("{record}{}", " ".repeat((1 << 20) - record.len())),
    );
    assert_eq!(counted_layered(&files, root.path()).1, 0);
}

#[test]
fn a_listing_as_old_as_the_limit_is_still_known() {
    let root = tempfile::tempdir().unwrap();
    let monitor = monitor_over(root.path());
    list_with_free(&monitor, large_disk(500));
    let at_limit = monitor.listed.lock().unwrap().unwrap().listed_at + DEFAULT_MEASUREMENT_TTL;
    probe_reads(&monitor, large_disk(500));
    let unknown_at = |now| monitor.evaluate_cached_at(now, config(), 0).volumes_unknown;
    assert!(!unknown_at(at_limit));
    assert!(unknown_at(at_limit + std::time::Duration::from_nanos(1)));
}

#[test]
fn refreshing_the_volume_files_lists_them_again() {
    let root = tempfile::tempdir().unwrap();
    let monitor = monitor_over(root.path());
    sparse_volume(root.path(), "a", GIB);
    monitor.refresh_volume_files();
    // What was listed, whether or not this host has free space to read.
    assert_eq!(monitor.volumes.lock().unwrap().unwritten_bytes, GIB);
}

#[test]
fn a_listed_layered_volume_is_counted_under_its_own_kind_only() {
    let none = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    layered_volume(root.path(), "a", 4096);
    let monitor = monitor_over(&none.path().join("files"))
        .with_layered_volume_root(root.path().to_path_buf());
    let mut found = None;
    monitor.refresh_volume_files_then(
        || Ok(large_disk(500)),
        |counted| {
            found = Some([
                counted.contains(&VolumeEntry::Layered("a".into())),
                counted.contains(&VolumeEntry::Plain("a".into())),
                counted.contains(&VolumeEntry::Layered("b".into())),
            ]);
        },
    );
    assert_eq!(found, Some([true, false, false]));
}

/// A reading with no btrfs usage. A listing's probe that then fails on usage
/// leaves it cached, older and higher than the reading beside the listing.
fn without_usage(free: u64) -> CacheDiskMeasurement {
    CacheDiskMeasurement {
        btrfs: None,
        ..large_disk(free)
    }
}

#[test]
fn a_volume_with_nothing_left_to_write_keeps_the_reading_beside_its_listing() {
    let held = [false, true, false];
    for (volume, expected) in [
        ("plain", held),
        ("layered", held),
        ("none", [true, true, false]),
    ] {
        let none = tempfile::tempdir().unwrap();
        let root = tempfile::tempdir().unwrap();
        let mut monitor = monitor_over(root.path());
        if volume == "plain" {
            sparse_volume(root.path(), "a", 0);
        }
        if volume == "layered" {
            // Written past all it may take.
            let made = layered_volume(root.path(), "a", 4096);
            std::fs::write(made.join("d"), vec![1; 64 * 1024]).unwrap();
            monitor = monitor_over(&none.path().join("files"))
                .with_layered_volume_root(root.path().to_path_buf());
        }
        probe_reads(&monitor, without_usage(116));
        // The listing's own reading is lower and does not replace the cached one.
        monitor.refresh_volume_files_then(
            || {
                Err(CacheDiskProbeError::Btrfs {
                    status: large_disk(114).status,
                    detail: "timed out".to_string(),
                })
            },
            |_| {},
        );
        let decision = monitor.evaluate_cached(config(), 64 * GIB);
        assert_eq!(decision.volume_unwritten_bytes, 0);
        assert_eq!(admitted(&decision), expected, "volume: {volume}");
    }
}

#[test]
fn a_listing_cut_short_still_holds_the_volume_seen_before() {
    let root = tempfile::tempdir().unwrap();
    let monitor = monitor_over(root.path());
    sparse_volume(root.path(), "a", 0);
    list_with_free(&monitor, large_disk(500));
    monitor.refresh_volume_files_with(
        |_, _| volumes::VolumeFiles {
            unlisted: true,
            ..volumes::VolumeFiles::default()
        },
        || Ok(large_disk(400)),
        |_| {},
    );
    let decision = monitor.evaluate_cached(config(), 0);
    assert_eq!(decision.listed_available_bytes, Some(400 * GIB));
}

#[test]
fn a_new_sandbox_is_judged_on_the_lower_reading_with_nothing_left_to_write() {
    for (volume, beside_listing, cached_later, expected) in [
        // The cached reading is older and higher.
        (true, 100, None, [false, true, false]),
        (false, 100, None, [true, true, true]),
        // The cached reading is newer and lower.
        (true, 500, Some(100), [false, false, false]),
    ] {
        let root = tempfile::tempdir().unwrap();
        if volume {
            sparse_volume(root.path(), "a", 0);
        }
        let monitor = monitor_over(root.path());
        probe_reads(&monitor, without_usage(500));
        monitor.refresh_volume_files_then(
            || {
                Err(CacheDiskProbeError::Btrfs {
                    status: large_disk(beside_listing).status,
                    detail: "timed out".to_string(),
                })
            },
            |_| {},
        );
        if let Some(later) = cached_later {
            probe_reads(&monitor, without_usage(later));
        }
        let decision = monitor.evaluate_cached(config(), 60 * GIB);
        assert_eq!(admitted(&decision), expected, "{volume} {beside_listing}");
    }
}

#[test]
fn a_first_listing_cut_short_holds_the_volume_it_saw() {
    for kind in ["plain", "layered"] {
        let seen = volumes::VolumeFiles {
            unwritten_bytes: GIB,
            ..volumes::VolumeFiles::unknown()
        };
        let root = tempfile::tempdir().unwrap();
        // Not a directory, so it cannot be listed and keeps what was seen.
        let layered_root = root.path().join("layered");
        let mut monitor = monitor_over(root.path());
        let mut plain = volumes::VolumeFiles::default();
        if kind == "plain" {
            plain = seen;
        } else {
            std::fs::write(&layered_root, "").unwrap();
            monitor = monitor.with_layered_volume_root(layered_root);
            *monitor.layered_volumes.lock().unwrap() = seen;
        }
        monitor.refresh_volume_files_with(|_, _| plain, || Ok(large_disk(400)), |_| {});
        let decision = monitor.evaluate_cached(config(), 0);
        assert_eq!(decision.volume_unwritten_bytes, GIB, "{kind}");
        assert_eq!(decision.listed_available_bytes, Some(400 * GIB), "{kind}");
    }
}

#[test]
fn a_volume_that_is_gone_from_a_whole_listing_is_no_longer_held() {
    let root = tempfile::tempdir().unwrap();
    let monitor = monitor_over(root.path());
    sparse_volume(root.path(), "a", 0);
    list_with_free(&monitor, large_disk(500));
    let held = monitor.evaluate_cached(config(), 0);
    assert_eq!(held.listed_available_bytes, Some(500 * GIB));
    std::fs::remove_dir_all(root.path().join("a")).unwrap();
    list_with_free(&monitor, large_disk(400));
    let gone = monitor.evaluate_cached(config(), 0);
    assert_eq!(gone.listed_available_bytes, None);
}

#[cfg(target_os = "linux")]
#[test]
fn a_volume_seen_by_a_listing_cut_short_keeps_the_reading_beside_it() {
    for case in [
        "first listing",
        "layered, kept",
        "whole listing not published",
    ] {
        let root = tempfile::tempdir().unwrap();
        let seen = tempfile::tempdir().unwrap();
        // Not a directory, so it cannot be listed and keeps what was seen.
        let file = seen.path().join("file");
        std::fs::write(&file, "").unwrap();
        std::fs::create_dir(root.path().join("a")).unwrap();
        let cut = || {
            volumes::tests::list_cut_after_a_written_volume(
                root.path(),
                &volumes::VolumeFiles::default(),
            )
        };
        let mut monitor = monitor_over(root.path());
        match case {
            "layered, kept" => {
                monitor = monitor.with_layered_volume_root(file);
                *monitor.layered_volumes.lock().unwrap() = cut();
            }
            "whole listing not published" => {
                monitor = monitor_over(&file);
                monitor.volumes.lock().unwrap().counted.insert("a".into());
            }
            _ => {}
        }
        probe_reads(&monitor, without_usage(116));
        monitor.refresh_volume_files_with(
            |root, previous| match case {
                "first listing" => volumes::tests::list_cut_after_a_written_volume(root, previous),
                _ => volumes::list_volume_files(root, previous),
            },
            || {
                Err(CacheDiskProbeError::Btrfs {
                    status: large_disk(114).status,
                    detail: "timed out".to_string(),
                })
            },
            |counted| assert!(!counted.contains(&VolumeEntry::Plain("a".into()))),
        );
        let decision = monitor.evaluate_cached(config(), 64 * GIB);
        assert_eq!(decision.volume_unwritten_bytes, 0, "{case}");
        assert_eq!(admitted(&decision), [false, true, false], "{case}");
    }
}

mod bad_entry_and_start {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::mpsc;

    const SIZES: [(u64, u64); 6] = [
        (80, 200),
        (250, 1024),
        (500, 1024),
        (565, 1024),
        (900, 1900),
        (1500, 1900),
    ];

    fn started_over(root: &Path, free: u64, total: u64) -> CacheDiskAdmissionDecision {
        let monitor = Arc::new(monitor_over(root));
        monitor
            .refresh_first_with(
                Duration::from_secs(10),
                volumes::list_volume_files,
                move || Ok(measurement(free * GIB, total * GIB)),
            )
            .unwrap();
        monitor.evaluate_cached(CacheDiskAdmissionConfig::default(), 0)
    }

    /// One bad entry, no volume. Every size that main admits must admit here.
    fn no_size_is_refused(kind: &str, root: &Path) {
        let mut refused = Vec::new();
        for (free, total) in SIZES {
            let here = started_over(root, free, total);
            let main = evaluate_cache_disk_measurement(
                CacheDiskAdmissionConfig::default(),
                measurement(free * GIB, total * GIB),
                0,
            );
            let new =
                |d: &CacheDiskAdmissionDecision| d.admits(CacheDiskAllocationClass::NewSandbox);
            if new(&main) && !new(&here) {
                refused.push((free, total));
            }
        }
        assert!(
            refused.is_empty(),
            "{kind}: new sandboxes refused at (free, total) GiB {refused:?}"
        );
    }

    #[test]
    fn a_broken_link_and_no_volume_refuses_no_new_sandbox() {
        let root = tempfile::tempdir().unwrap();
        std::os::unix::fs::symlink("/nowhere/at/all", root.path().join("gone")).unwrap();
        no_size_is_refused("broken-link", root.path());
    }

    #[test]
    fn a_link_to_an_empty_folder_and_no_volume_refuses_no_new_sandbox() {
        let root = tempfile::tempdir().unwrap();
        let elsewhere = tempfile::tempdir().unwrap();
        std::os::unix::fs::symlink(elsewhere.path(), root.path().join("link")).unwrap();
        no_size_is_refused("link-to-empty", root.path());
    }

    #[test]
    fn a_folder_named_disk_img_and_no_volume_refuses_no_new_sandbox() {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(root.path().join("x").join("disk.img")).unwrap();
        no_size_is_refused("disk.img-is-folder", root.path());
    }

    #[test]
    fn control_no_entry_a_plain_file_and_an_empty_folder_refuse_nothing() {
        let root = tempfile::tempdir().unwrap();
        no_size_is_refused("empty-root", root.path());
        std::fs::write(root.path().join("stray"), b"x").unwrap();
        std::fs::create_dir(root.path().join("empty")).unwrap();
        no_size_is_refused("plain-stray", root.path());
        no_size_is_refused("absent-root", &root.path().join("absent"));
    }

    /// The start with no volume, where call number `hangs_at` of the disk look
    /// never comes back. Answers whether the start ended in 10 s, and the looks.
    fn start_with_a_hung_look(hangs_at: usize) -> (bool, usize) {
        let root = tempfile::tempdir().unwrap();
        let monitor = Arc::new(monitor_over(root.path()));
        let looks = Arc::new(AtomicUsize::new(0));
        let (free, held) = mpsc::channel::<()>();
        let held = Arc::new(Mutex::new(held));
        let (ended, has_ended) = mpsc::channel();
        let counted = Arc::clone(&looks);
        let start = std::thread::spawn(move || {
            let result = monitor.refresh_first_with(
                Duration::from_secs(2),
                volumes::list_volume_files,
                move || {
                    if counted.fetch_add(1, Ordering::SeqCst) + 1 == hangs_at {
                        let _ = held.lock().unwrap().recv();
                    }
                    Ok(measurement(500 * GIB, 1024 * GIB))
                },
            );
            let _ = ended.send(result.is_ok());
        });
        let done = has_ended.recv_timeout(Duration::from_secs(10)).is_ok();
        let seen = looks.load(Ordering::SeqCst);
        drop(free);
        start.join().unwrap();
        (done, seen)
    }

    #[test]
    fn control_a_start_with_no_hung_look_ends() {
        assert!(start_with_a_hung_look(99).0);
    }

    #[test]
    fn a_start_with_no_volume_ends_when_a_second_look_hangs() {
        let (ended, looks) = start_with_a_hung_look(2);
        assert!(ended, "the start waits for a second look ({looks} looks)");
    }

    #[test]
    fn control_an_attach_is_still_refused_beside_a_bad_entry() {
        let root = tempfile::tempdir().unwrap();
        std::os::unix::fs::symlink("/nowhere/at/all", root.path().join("gone")).unwrap();
        for (free, total) in &SIZES[..3] {
            let decision = started_over(root.path(), *free, *total);
            assert!(
                !decision.admits(CacheDiskAllocationClass::VolumeAttach),
                "{free} of {total}"
            );
            assert_eq!(decision.unreadable_volume_entries, 1);
        }
    }

    #[test]
    fn a_bad_entry_beside_a_volume_adds_nothing_to_what_a_new_sandbox_is_charged() {
        let root = tempfile::tempdir().unwrap();
        sparse_volume(root.path(), "a", 400 * GIB);
        std::os::unix::fs::symlink("/nowhere/at/all", root.path().join("gone")).unwrap();

        let roomy = started_over(root.path(), 500, 1024);
        assert_eq!(admitted(&roomy), [true, true, false]);
        // The volume that can be read is still charged.
        let tight = started_over(root.path(), 440, 1024);
        assert_eq!(admitted(&tight), [false, true, false]);
    }

    /// The free space rises after the listing, and nothing is listed again.
    #[test]
    fn a_bad_entry_holds_a_new_sandbox_to_no_older_free_space_reading() {
        for case in ["bad entry", "bad entry, cut short", "unlistable root"] {
            let folder = tempfile::tempdir().unwrap();
            let root = folder.path().join("root");
            if case == "unlistable root" {
                std::fs::write(&root, "").unwrap();
            } else {
                std::fs::create_dir(&root).unwrap();
                std::os::unix::fs::symlink("/nowhere/at/all", root.join("gone")).unwrap();
            }
            let monitor = monitor_over(&root);
            monitor.refresh_volume_files_with(
                |root, previous| {
                    let listed = volumes::list_volume_files(root, previous);
                    volumes::VolumeFiles {
                        unlisted: listed.unlisted || case == "bad entry, cut short",
                        ..listed
                    }
                },
                || Ok(large_disk(10)),
                |_| {},
            );
            let low = monitor.evaluate_cached(config(), 0);
            assert!(!low.admits(CacheDiskAllocationClass::NewSandbox), "{case}");

            probe_reads(&monitor, large_disk(500));
            let freed = monitor.evaluate_cached(config(), 0);
            assert!(freed.admits(CacheDiskAllocationClass::NewSandbox), "{case}");
        }
    }

    #[test]
    fn a_start_ends_when_the_listing_and_then_the_look_hang() {
        let root = tempfile::tempdir().unwrap();
        let monitor = Arc::new(monitor_over(root.path()));
        let (finish, may_finish) = mpsc::channel::<()>();
        let (free, held) = mpsc::channel::<()>();
        let held = Arc::new(Mutex::new(held));
        let (ended, has_ended) = mpsc::channel();
        let first = Arc::clone(&monitor);
        let start = std::thread::spawn(move || {
            let result = first.refresh_first_with(
                Duration::from_millis(100),
                move |_, previous| {
                    let _ = may_finish.recv();
                    previous.clone()
                },
                move || {
                    let _ = held.lock().unwrap().recv();
                    Ok(small_disk())
                },
            );
            let _ = ended.send(result.is_ok());
        });
        let result = has_ended.recv_timeout(Duration::from_secs(10));
        let state = monitor.evaluate_cached(config(), 0).state;
        drop(finish);
        drop(free);
        start.join().unwrap();
        assert_eq!(result, Ok(false), "the start waits for the look");
        assert_eq!(state, CacheDiskAdmissionState::Unavailable);
    }

    #[test]
    fn a_look_slower_than_the_wait_is_the_only_one_after_a_listing_in_time() {
        let root = tempfile::tempdir().unwrap();
        let monitor = Arc::new(monitor_over(root.path()));
        let looks = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&looks);
        let result = monitor.refresh_first_with(
            Duration::from_millis(200),
            volumes::list_volume_files,
            move || {
                counted.fetch_add(1, Ordering::SeqCst);
                std::thread::sleep(Duration::from_millis(600));
                Ok(small_disk())
            },
        );
        assert!(matches!(result, Err(CacheDiskProbeError::TimedOut)));
        assert_eq!(looks.load(Ordering::SeqCst), 1);
        let until = std::time::Instant::now() + Duration::from_secs(10);
        while monitor.evaluate_cached(config(), 0).state != CacheDiskAdmissionState::Ready {
            assert!(
                std::time::Instant::now() < until,
                "the look was not published"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        let decision = monitor.evaluate_cached(config(), 0);
        assert_eq!(decision.state, CacheDiskAdmissionState::Ready);
    }

    #[test]
    fn a_start_ends_when_the_look_after_a_listing_in_time_hangs() {
        let root = tempfile::tempdir().unwrap();
        let monitor = Arc::new(monitor_over(root.path()));
        let looks = Arc::new(AtomicUsize::new(0));
        let (free, held) = mpsc::channel::<()>();
        let held = Arc::new(Mutex::new(held));
        let (ended, has_ended) = mpsc::channel();
        let first = Arc::clone(&monitor);
        let counted = Arc::clone(&looks);
        let start = std::thread::spawn(move || {
            let result = first.refresh_first_with(
                Duration::from_millis(200),
                volumes::list_volume_files,
                move || {
                    counted.fetch_add(1, Ordering::SeqCst);
                    let _ = held.lock().unwrap().recv();
                    Ok(small_disk())
                },
            );
            let _ = ended.send(matches!(result, Err(CacheDiskProbeError::TimedOut)));
        });
        let result = has_ended.recv_timeout(Duration::from_secs(10));
        let seen = looks.load(Ordering::SeqCst);
        drop(free);
        start.join().unwrap();
        assert_eq!(result, Ok(true), "the start waits for the look");
        assert_eq!(seen, 1);

        // The look that was given up on still publishes what it read.
        let until = std::time::Instant::now() + Duration::from_secs(10);
        while monitor.evaluate_cached(config(), 0).state != CacheDiskAdmissionState::Ready {
            assert!(
                std::time::Instant::now() < until,
                "the look was not published"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(looks.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn a_listing_and_a_look_that_are_each_within_the_wait_end_the_start_with_the_look() {
        let root = tempfile::tempdir().unwrap();
        let monitor = Arc::new(monitor_over(root.path()));
        let looks = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&looks);
        let result = monitor.refresh_first_with(
            Duration::from_secs(2),
            |root, previous| {
                std::thread::sleep(Duration::from_millis(1200));
                volumes::list_volume_files(root, previous)
            },
            move || {
                counted.fetch_add(1, Ordering::SeqCst);
                std::thread::sleep(Duration::from_millis(1200));
                Ok(small_disk())
            },
        );
        assert!(result.is_ok(), "{result:?}");
        assert_eq!(looks.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn a_look_that_dies_after_a_listing_in_time_is_taken_again() {
        let root = tempfile::tempdir().unwrap();
        let monitor = Arc::new(monitor_over(root.path()));
        let looks = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&looks);
        let result = monitor.refresh_first_with(
            Duration::from_secs(10),
            volumes::list_volume_files,
            move || {
                assert!(counted.fetch_add(1, Ordering::SeqCst) > 0, "the look dies");
                Ok(small_disk())
            },
        );
        assert!(result.is_ok(), "{result:?}");
        assert_eq!(looks.load(Ordering::SeqCst), 2);
    }
}

#[test]
fn a_monitor_with_volumes_off_counts_no_file_and_no_layered_volume() {
    let root = tempfile::tempdir().unwrap();
    sparse_volume(root.path(), "left", 2048 * GIB);
    for on in [false, true] {
        let monitor = monitor_over(root.path())
            .with_volumes(on)
            .with_layered_volume_root(root.path().to_path_buf());
        list_with_free(&monitor, large_disk(500));
        let decision = monitor.evaluate_cached(config(), 0);
        assert_eq!(decision.volume_unwritten_bytes > 0, on);
        assert_eq!(decision.listed_available_bytes.is_some(), on);
        assert_eq!(monitor.counts_volumes(), on);
        assert_eq!(monitor.counts_layered_volumes(), on);
    }
}

/// Volume promises change what is published only, and only an open state.
#[test]
fn published_warns_of_volume_promises_and_leaves_every_other_state() {
    let decide = |free: u64, unwritten: u64, unreadable: u64| {
        let mut decision = evaluate_cache_disk_measurement(config(), large_disk(free), 0);
        decision.volume_unwritten_bytes = unwritten * GIB;
        decision.unreadable_volume_bytes = unreadable * GIB;
        decision
    };
    let told = |decision: &CacheDiskAdmissionDecision| {
        (decision.state, decision.reason, decision.detail.clone())
    };
    // The floor is 51.2 GiB and the offer line 102.4 GiB.
    for (free, unwritten, unreadable, closes) in [
        (500, 0, 0, false),
        (500, 397, 0, false),
        (500, 398, 0, true),
        // An entry that cannot be read promises nothing here.
        (500, 448, 448, false),
    ] {
        let decision = decide(free, unwritten, unreadable);
        assert_eq!(decision.state, CacheDiskAdmissionState::Ready);
        let published = decision.clone().published();
        if closes {
            assert_eq!(published.state, CacheDiskAdmissionState::Warning);
            assert_eq!(
                published.reason,
                CacheDiskAdmissionReason::DiskCommittedToVolumes
            );
        } else {
            assert_eq!(told(&published), told(&decision), "{free} {unwritten}");
        }
    }
    let unavailable = CacheDiskAdmissionDecision {
        state: CacheDiskAdmissionState::Unavailable,
        reason: CacheDiskAdmissionReason::DiskUnknownStale,
        detail: "probe failed".to_string(),
        ..decide(500, 448, 0)
    };
    for (decision, state) in [
        (decide(20, 448, 0), CacheDiskAdmissionState::Full),
        (decide(80, 448, 0), CacheDiskAdmissionState::Warning),
        (unavailable, CacheDiskAdmissionState::Unavailable),
    ] {
        assert_eq!(decision.state, state);
        assert_eq!(
            told(&decision.clone().published()),
            told(&decision),
            "{state:?}"
        );
    }
}

#[test]
fn room_beside_volumes_takes_promises_and_the_save_reserve_and_stops_at_zero() {
    for (available, unwritten, reserve, room) in [
        (100, 30, 0, 70),
        (100, 30, 4, 66),
        (100, 98, 4, 0),
        (100, 101, 0, 0),
    ] {
        assert_eq!(room_beside_volumes(available, unwritten, reserve), room);
    }
}
