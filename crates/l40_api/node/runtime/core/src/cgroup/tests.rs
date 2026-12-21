use super::*;

#[test]
fn parent_memory_cap_leaves_ten_percent_of_host_ram() {
    let root = tempfile::tempdir().unwrap();
    // 256 GiB host: the shared limit is not the sum of per-slot ceilings.
    let limit = apply_parent_memory_limit_at(
        root.path(),
        "MemTotal:       268435456 kB\nMemAvailable:   1024 kB\n",
        None,
    )
    .unwrap();

    assert_eq!(limit.host_memory_bytes, 274_877_906_944);
    assert_eq!(limit.reserve_bytes, 27_487_790_695);
    assert_eq!(limit.memory_max, "247389487104");
    assert_eq!(
        fs::read_to_string(root.path().join("memory.max")).unwrap(),
        limit.memory_max
    );
    assert_eq!(
        fs::read_to_string(root.path().join("memory.swap.max")).unwrap(),
        "0"
    );

    // A non-divisible total must round down, never above 90%.
    let limit = apply_parent_memory_limit_at(root.path(), "MemTotal: 2048 kB\n", None).unwrap();
    assert_eq!(limit.memory_max, "1048576");
}

#[test]
fn parent_memory_cap_applies_explicit_reserve_and_rounds_down_to_mib() {
    let root = tempfile::tempdir().unwrap();
    // 256 GiB host with 16 GiB explicit reserve leaves 240 GiB.
    let limit =
        apply_parent_memory_limit_at(root.path(), "MemTotal: 268435456 kB\n", Some(16 * 1024))
            .unwrap();

    assert_eq!(limit.host_memory_bytes, 256 * 1024 * MIB_BYTES);
    assert_eq!(limit.reserve_bytes, 16 * 1024 * MIB_BYTES);
    assert_eq!(limit.memory_max, (240 * 1024 * MIB_BYTES).to_string());
    assert_eq!(
        fs::read_to_string(root.path().join("memory.max")).unwrap(),
        limit.memory_max
    );
    assert_eq!(
        fs::read_to_string(root.path().join("memory.swap.max")).unwrap(),
        "0"
    );

    // Non-MiB-aligned MemTotal rounds down so the reserve is never undercut.
    let limit = apply_parent_memory_limit_at(
        root.path(),
        "MemTotal: 2098688 kB\n", // 2049.5 MiB
        Some(MIN_PARENT_MEMORY_RESERVE_MIB),
    )
    .unwrap();
    assert_eq!(limit.memory_max, (1025 * MIB_BYTES).to_string());
}

#[test]
fn parent_memory_reserve_guard_rejects_too_small_or_excessive_values() {
    let root = tempfile::tempdir().unwrap();
    fs::write(root.path().join("memory.max"), "original").unwrap();
    fs::write(root.path().join("memory.swap.max"), "0").unwrap();

    for reserve_mib in [0, 1, MIN_PARENT_MEMORY_RESERVE_MIB - 1] {
        assert!(matches!(
            apply_parent_memory_limit_at(
                root.path(),
                "MemTotal: 268435456 kB\n",
                Some(reserve_mib),
            ),
            Err(ParentMemoryLimitError::ReserveBelowMinimum {
                reserve_mib: actual,
                min_mib: MIN_PARENT_MEMORY_RESERVE_MIB,
            }) if actual == reserve_mib
        ));
    }

    // 2 GiB host: reserving 2048 MiB leaves 0, reserving 2047.5 MiB leaves < 1 MiB,
    // and u64::MAX overflows byte conversion.
    for (meminfo, reserve_mib) in [
        ("MemTotal: 2097152 kB\n", 2048),
        ("MemTotal: 2097152 kB\n", 4096),
        ("MemTotal: 1049088 kB\n", 1024), // 1024.5 MiB - 1024 MiB = 0.5 MiB -> rounds to 0
        ("MemTotal: 2097152 kB\n", u64::MAX),
    ] {
        assert!(matches!(
            apply_parent_memory_limit_at(root.path(), meminfo, Some(reserve_mib)),
            Err(ParentMemoryLimitError::ReserveExceedsHostMemory { .. })
        ));
    }

    assert_eq!(
        fs::read_to_string(root.path().join("memory.max")).unwrap(),
        "original"
    );
    assert_eq!(
        fs::read_to_string(root.path().join("memory.swap.max")).unwrap(),
        "0"
    );
}

#[test]
fn invalid_host_memory_does_not_change_parent_limits() {
    let root = tempfile::tempdir().unwrap();
    fs::write(root.path().join("memory.max"), "max").unwrap();
    fs::write(root.path().join("memory.swap.max"), "0").unwrap();
    for meminfo in [
        "",
        "MemAvailable: 1024 kB\n",
        "MemTotal: 0 kB\n",
        "MemTotal: 1 kB\n",
        "MemTotal: invalid kB\n",
        "MemTotal: 1024 MB\n",
        "MemTotal: 1024\n",
        "MemTotal: 18446744073709551615 kB\n",
    ] {
        assert!(matches!(
            apply_parent_memory_limit_at(root.path(), meminfo, None),
            Err(ParentMemoryLimitError::InvalidMemTotal)
        ));
        assert_eq!(
            fs::read_to_string(root.path().join("memory.max")).unwrap(),
            "max"
        );
        assert_eq!(
            fs::read_to_string(root.path().join("memory.swap.max")).unwrap(),
            "0"
        );
    }
}

#[test]
fn parent_memory_write_failure_is_not_ignored() {
    let root = tempfile::tempdir().unwrap();
    fs::create_dir(root.path().join("memory.max")).unwrap();
    assert!(matches!(
        apply_parent_memory_limit_at(root.path(), "MemTotal: 2048 kB\n", None),
        Err(ParentMemoryLimitError::Write { .. })
    ));
    assert!(!root.path().join("memory.swap.max").exists());
}

#[test]
fn termination_waits_for_known_quiescence_and_removal() {
    // Synthetic filesystem observations: the async supervisor owns timing.
    let root = tempfile::tempdir().unwrap();
    let paths = [root.path().join("sidecar"), root.path().join("vm")];
    for path in &paths {
        fs::create_dir(path).unwrap();
        fs::write(path.join("cgroup.kill"), "").unwrap();
        fs::write(path.join("cgroup.events"), "populated 1\n").unwrap();
    }
    for _ in 0..60 {
        assert!(matches!(
            try_terminate_cgroup_paths(&paths).unwrap(),
            CgroupRemovalOutcome::Busy {
                observation: CgroupBusyObservation::Populated { .. },
                ..
            }
        ));
    }
    for path in &paths {
        assert_eq!(fs::read_to_string(path.join("cgroup.kill")).unwrap(), "1");
    }
    fs::remove_dir_all(&paths[0]).unwrap();
    assert!(matches!(
        try_terminate_cgroup_paths(&paths).unwrap(),
        CgroupRemovalOutcome::Busy { .. }
    ));
    fs::remove_dir_all(&paths[1]).unwrap();
    assert!(
        matches!(
            try_terminate_cgroup_paths(&paths).unwrap(),
            CgroupRemovalOutcome::Removed(_)
        ),
        "repeated Stop is idempotent"
    );
}

#[test]
fn termination_never_treats_unknown_population_as_empty() {
    for events in [Some("populated unknown\n"), None] {
        let root = tempfile::tempdir().unwrap();
        if let Some(events) = events {
            fs::write(root.path().join("cgroup.events"), events).unwrap();
        }
        try_terminate_cgroup_paths(&[root.path().to_owned()]).unwrap_err();
        assert!(root.path().exists());
    }
}

#[test]
fn empty_cgroup_removal_completes_without_retry() {
    let root = tempfile::tempdir().unwrap();
    let cgroup_path = root.path().join("sandbox");
    fs::create_dir(&cgroup_path).unwrap();

    let report = remove_cgroup_path(&cgroup_path).unwrap();

    assert!(report.present);
    assert!(report.removed);
    assert_eq!(report.attempts, 1);
    assert_eq!(report.cgroup_kill_requests, 0);
    assert_eq!(report.killed_pids, 0);
    assert!(!cgroup_path.exists());
}

#[test]
fn removal_recurses_into_child_cgroups() {
    // A jailer-created nested cgroup leaves child directories under the
    // sandbox cgroup. A flat rmdir of the parent fails while children exist;
    // removal must descend and remove them bottom-up first.
    let root = tempfile::tempdir().unwrap();
    let cgroup_path = root.path().join("sandbox");
    fs::create_dir(&cgroup_path).unwrap();
    let child = cgroup_path.join("child");
    fs::create_dir(&child).unwrap();
    fs::create_dir(child.join("grandchild")).unwrap();

    let report = remove_cgroup_path(&cgroup_path)
        .expect("removal should recurse into child cgroups and succeed");

    assert!(report.removed);
    assert_eq!(report.child_cgroups_removed, 2);
    assert!(!cgroup_path.exists());
}

#[test]
fn reclaim_never_removes_a_populated_cgroup() {
    // Safety invariant: a populated (live) cgroup must be left untouched, so
    // a racing or mis-classified live sandbox is never disturbed.
    let root = tempfile::tempdir().unwrap();
    let cgroup_path = root.path().join("019efbf4-975e-7673-a2a4-4a7b9ad2e63a");
    fs::create_dir(&cgroup_path).unwrap();
    fs::write(cgroup_path.join("cgroup.kill"), "").unwrap();
    fs::write(cgroup_path.join("cgroup.events"), "populated 1\nfrozen 0\n").unwrap();

    assert_eq!(
        reclaim_unpopulated_cgroup(&cgroup_path).unwrap(),
        OrphanReclaimOutcome::Populated
    );
    assert!(cgroup_path.exists(), "populated cgroup must not be removed");
    assert_eq!(
        fs::read_to_string(cgroup_path.join("cgroup.kill")).unwrap(),
        "",
        "a shared live cgroup must not be signalled"
    );
}

#[test]
fn reclaim_removes_unpopulated_cgroup_with_children() {
    let root = tempfile::tempdir().unwrap();
    let cgroup_path = root.path().join("sandbox");
    fs::create_dir(&cgroup_path).unwrap();
    // No cgroup.events file => unpopulated. (On a real cgroupfs the kernel
    // reclaims control files atomically on rmdir; a regular fs does not, so
    // the unit test must not leave stray files in the directory.)
    fs::create_dir(cgroup_path.join("child")).unwrap();

    assert_eq!(
        reclaim_unpopulated_cgroup(&cgroup_path).unwrap(),
        OrphanReclaimOutcome::Reclaimed
    );
    assert!(!cgroup_path.exists());
}

#[test]
fn reclaim_reports_absent_when_already_gone() {
    let root = tempfile::tempdir().unwrap();
    let cgroup_path = root.path().join("missing");
    assert_eq!(
        reclaim_unpopulated_cgroup(&cgroup_path).unwrap(),
        OrphanReclaimOutcome::Absent
    );
}

#[test]
fn list_sandbox_cgroup_dirs_classifies_naming() {
    let root = tempfile::tempdir().unwrap();
    let id = "019efbf4-975e-7673-a2a4-4a7b9ad2e63a";
    fs::create_dir(root.path().join(format!("sbx-{id}"))).unwrap();
    fs::create_dir(root.path().join(id)).unwrap();
    fs::create_dir(root.path().join("notasandbox")).unwrap(); // no '-' => ignored
    // Dashed, >8 chars, but NOT a valid SandboxId: a non-sandbox cgroup
    // under the SPACE parent must never be matched by the destructive sweep.
    fs::create_dir(root.path().join("warm-pool")).unwrap();
    fs::create_dir(root.path().join("sbx-not-a-uuid")).unwrap();
    fs::write(root.path().join("cgroup.procs"), "").unwrap(); // a file => ignored

    let dirs = list_sandbox_cgroup_dirs_in(root.path());
    let ids: Vec<&String> = dirs.iter().map(|(id, _)| id).collect();
    assert_eq!(ids.iter().filter(|i| i.as_str() == id).count(), 2);
    assert!(!ids.iter().any(|i| i.as_str() == "notasandbox"));
    assert!(
        !ids.iter().any(|i| i.as_str() == "warm-pool"),
        "dashed non-sandbox cgroup must not be matched by the reclaim sweep"
    );
    assert!(
        !ids.iter().any(|i| i.as_str() == "not-a-uuid"),
        "sbx-<non-uuid> must not be matched by the reclaim sweep"
    );
}

#[test]
fn invalid_combined_update_leaves_all_cgroup_limits_unchanged() {
    let root = tempfile::tempdir().unwrap();
    for name in ["cpu.max", "memory.max", "pids.max"] {
        fs::write(root.path().join(name), "original").unwrap();
    }
    for (cpu, memory, pids) in [
        (Some(0), Some(512), Some(64)),
        (Some(2), Some(0), Some(64)),
        (Some(2), Some(u64::MAX), Some(64)),
        (Some(2), Some(512), Some(0)),
    ] {
        assert!(matches!(
            update_cgroup_at(root.path(), cpu, memory, pids),
            Err(CgroupUpdateError::Invalid(_))
        ));
        for name in ["cpu.max", "memory.max", "pids.max"] {
            assert_eq!(
                fs::read_to_string(root.path().join(name)).unwrap(),
                "original"
            );
        }
    }
}

#[test]
fn resize_records_only_landed_limits_at_the_write_boundary() {
    use std::time::Instant;
    let root = tempfile::tempdir().unwrap();
    let path = root.path();
    let memory = path.join("memory.max");
    fs::write(path.join("cpu.max"), "400000 100000").unwrap();
    fs::write(&memory, (1152 * MIB_BYTES).to_string()).unwrap();
    let read = || {
        applied_resources(
            path,
            Some(MemoryAllocation {
                guest_mib: 1024,
                cgroup_mib: 1152,
            }),
        )
    };
    let initial = read();
    assert_eq!(
        initial,
        AppliedResources {
            vcpu: Some(4),
            memory_mib: Some(1024)
        }
    );
    let rejected = apply_limits(path, Some(2), Some(640), None, Some(0), |_, _| {
        panic!("rejected update")
    });
    assert!(matches!(
        rejected,
        Err(CgroupUpdateError::MemoryBelowCurrentLimit { .. })
    ));
    assert_eq!(read(), initial);

    let mut writes = Vec::new();
    let before = Instant::now();
    let result = apply_limits(path, Some(2), Some(2176), None, Some(0), |at, change| {
        writes.push((at, change));
        assert_eq!(
            read(),
            AppliedResources {
                vcpu: Some(2),
                ..initial
            }
        );
        // Fail the second write after preflight, preserving the old limit.
        fs::rename(&memory, path.join("previous")).unwrap();
        fs::create_dir(&memory).unwrap();
    });
    assert!(matches!(result, Err(CgroupUpdateError::Write { .. })));
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0].1, AppliedLimit::Vcpu(2));
    assert!((before..=Instant::now()).contains(&writes[0].0));
    fs::remove_dir(&memory).unwrap();
    fs::rename(path.join("previous"), &memory).unwrap();
    assert_eq!(
        read(),
        AppliedResources {
            vcpu: Some(2),
            ..initial
        }
    );

    apply_limits(
        path,
        Some(3),
        Some(2176),
        Some(32),
        Some(0),
        |at, change| {
            if change == AppliedLimit::Vcpu(3) {
                assert_eq!(read().memory_mib, Some(1024));
            }
            writes.push((at, change));
        },
    )
    .unwrap();
    assert_eq!(
        writes.iter().map(|w| w.1).collect::<Vec<_>>(),
        [
            AppliedLimit::Vcpu(2),
            AppliedLimit::Vcpu(3),
            AppliedLimit::GuestMemoryMib(Some(2048))
        ]
    );
    assert!(writes.windows(2).all(|pair| pair[0].0 <= pair[1].0));
    assert_eq!(read().memory_mib, None);
    // 2048 guest MiB + 128 fixed + 8 scaled. Old senders lack the policy.
    for (scale, expected) in [(Some(256), Some(2048)), (None, None)] {
        apply_limits(path, None, Some(2184), None, scale, |at, change| {
            writes.push((at, change));
        })
        .unwrap();
        assert_eq!(
            writes.last().unwrap().1,
            AppliedLimit::GuestMemoryMib(expected)
        );
    }
    let observed = |cgroup_mib| {
        applied_resources(
            path,
            Some(MemoryAllocation {
                guest_mib: 2048,
                cgroup_mib,
            }),
        )
        .memory_mib
    };
    assert_eq!(observed(2176), None);
    assert_eq!(observed(2184), Some(2048));
}

/// A live memory update raises a VM's `memory.max` or writes the same limit
/// again, but never lowers it, and a refused update writes no limit at all:
/// the guest keeps the memory it booted with and can touch all of it.
#[test]
fn memory_update_never_lowers_a_running_vm_limit() {
    let root = tempfile::tempdir().unwrap();
    let mib: u64 = 1024 * 1024;
    let read = |name: &str| fs::read_to_string(root.path().join(name)).unwrap();
    // As launch leaves a 1 GiB guest: its memory plus 128 MiB headroom.
    fs::write(root.path().join("cpu.max"), "200000 100000").unwrap();
    fs::write(
        root.path().join("memory.max"),
        ((1024 + 128) * mib).to_string(),
    )
    .unwrap();
    fs::write(root.path().join("pids.max"), "64").unwrap();

    assert!(matches!(
        update_cgroup_at(root.path(), Some(1), Some(512 + 128), Some(32)),
        Err(CgroupUpdateError::MemoryBelowCurrentLimit {
            requested_mib: 640,
            current_mib: 1152,
        })
    ));
    assert_eq!(read("cpu.max"), "200000 100000");
    assert_eq!(read("memory.max"), (1152 * mib).to_string());
    assert_eq!(read("pids.max"), "64");

    update_cgroup_at(root.path(), None, Some(1152), None).unwrap();
    assert_eq!(read("memory.max"), (1152 * mib).to_string());

    update_cgroup_at(root.path(), None, Some(2048 + 128), None).unwrap();
    assert_eq!(read("memory.max"), (2176 * mib).to_string());
    assert!(matches!(
        update_cgroup_at(root.path(), None, Some(1152), None),
        Err(CgroupUpdateError::MemoryBelowCurrentLimit { .. })
    ));
    assert_eq!(read("memory.max"), (2176 * mib).to_string());

    fs::write(root.path().join("memory.max"), "max\n").unwrap();
    assert!(matches!(
        update_cgroup_at(root.path(), None, Some(2176), None),
        Err(CgroupUpdateError::MemoryBelowCurrentLimit { .. })
    ));
}

#[test]
fn cpu_budget_comes_from_resolved_launch_limits() {
    for requested in [None, Some(1), Some(8)] {
        let limits = CgroupLimits::from_request(requested, None, None);
        assert_eq!(
            limits.cpu_budget().unwrap().get().get(),
            requested.unwrap_or(DEFAULT_VCPU_COUNT)
        );
    }
    for raw in ["max 100000", "0 100000", "100000 0", "150000 100000", "bad"] {
        let limits = CgroupLimits {
            cpu_max: raw.into(),
            ..Default::default()
        };
        assert!(limits.cpu_budget().is_err(), "{raw}");
    }
}

#[test]
fn legacy_cpu_updates_only_reduce_the_current_rate() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("cpu.max");
    for (current, requested, expected) in [
        ("800000 100000", 8, true),
        ("800000 100000", 4, true),
        ("200000 100000", 4, false),
        ("300000 200000", 1, true),
        ("300000 200000", 2, false),
        ("max 100000", 8, true),
    ] {
        std::fs::write(&path, current).unwrap();
        assert_eq!(
            cpu_quota_is_nonincreasing_at(directory.path(), requested).unwrap(),
            expected,
            "{current}, {requested}"
        );
    }
    for invalid in ["", "1 0", "max 0", "bogus 100000", "100000 100000 extra"] {
        std::fs::write(&path, invalid).unwrap();
        assert!(
            cpu_quota_is_nonincreasing_at(directory.path(), 1).is_err(),
            "{invalid}"
        );
    }
    std::fs::remove_file(path).unwrap();
    cpu_quota_is_nonincreasing_at(directory.path(), 1).unwrap_err();
}

#[test]
fn scaled_guest_memory_max_is_the_largest_guest_whose_headroom_fits() {
    let fixed = DEFAULT_SANDBOX_MEMORY_HEADROOM_MIB;
    for per_mib in [None, NonZeroU64::new(256), NonZeroU64::new(1)] {
        let headroom = |guest| sandbox_memory_headroom_for_guest_mib(guest, fixed, per_mib);
        assert_eq!(
            sandbox_guest_memory_max_scaled_mib(fixed - 1, fixed, per_mib),
            None
        );
        for cgroup_mib in fixed..70_000 {
            let guest = sandbox_guest_memory_max_scaled_mib(cgroup_mib, fixed, per_mib).unwrap();
            assert!(
                guest + headroom(guest) <= cgroup_mib,
                "{per_mib:?} {cgroup_mib}"
            );
            assert!(
                guest + 1 + headroom(guest + 1) > cgroup_mib,
                "{per_mib:?} {cgroup_mib}"
            );
        }
    }
    assert_eq!(
        sandbox_memory_headroom_for_guest_mib(32768, fixed, NonZeroU64::new(256)),
        fixed + 128
    );
}

#[test]
fn cpu_weight_update_writes_only_a_set_in_range_weight() {
    let root = tempfile::tempdir().unwrap();
    let read = || fs::read_to_string(root.path().join("cpu.weight")).unwrap();
    fs::write(root.path().join("cpu.weight"), "100").unwrap();

    update_cgroup_cpu_weight_at(root.path(), None).unwrap();
    assert_eq!(read(), "100");

    update_cgroup_cpu_weight_at(root.path(), Some(800)).unwrap();
    assert_eq!(read(), "800");

    for weight in [0, 10_001] {
        assert!(matches!(
            update_cgroup_cpu_weight_at(root.path(), Some(weight)),
            Err(CgroupUpdateError::Invalid(_))
        ));
    }
    assert_eq!(read(), "800");
}

#[test]
fn a_reused_vm_cgroup_drops_the_previous_vms_cpu_weight() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().to_str().unwrap();
    let weight = || fs::read_to_string(root.path().join("cpu.weight")).unwrap();
    fs::write(root.path().join("cpu.weight"), "800").unwrap();

    reapply_reused_vm_cgroup_limits_at(path, &CgroupLimits::default()).unwrap();
    assert_eq!(weight(), "100");

    let weighted = CgroupLimits::default().with_cpu_weight(Some(400));
    reapply_reused_vm_cgroup_limits_at(path, &weighted).unwrap();
    assert_eq!(weight(), "400");
}

#[test]
fn cpu_weight_scales_with_vcpus_within_the_kernel_range() {
    assert_eq!(sandbox_cpu_weight(1, 100), 100);
    assert_eq!(sandbox_cpu_weight(8, 100), 800);
    assert_eq!(sandbox_cpu_weight(200, 100), 10_000);
    assert_eq!(sandbox_cpu_weight(u32::MAX, u32::MAX), 10_000);
}
