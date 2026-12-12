use std::str::FromStr;

use super::*;

fn sandbox_id(value: &str) -> SandboxId {
    SandboxId::from_str(value).unwrap()
}

fn sources(total_mib: u64, available_mib: u64) -> (tempfile::TempDir, MemoryAdmissionSources) {
    let root = tempfile::tempdir().unwrap();
    let meminfo_path = root.path().join("meminfo");
    std::fs::write(
        &meminfo_path,
        format!(
            "MemTotal:       {} kB\nMemAvailable:   {} kB\n",
            total_mib * KIB_PER_MIB,
            available_mib * KIB_PER_MIB
        ),
    )
    .unwrap();
    let cgroup_base = root.path().join("cgroups");
    std::fs::create_dir(&cgroup_base).unwrap();
    let sources = MemoryAdmissionSources::new(meminfo_path, cgroup_base);
    (root, sources)
}

fn write_cgroup(
    sources: &MemoryAdmissionSources,
    sandbox_id: SandboxId,
    current_mib: u64,
    maximum_mib: u64,
) {
    let cgroup_path = sources.firecracker_cgroup_base.join(sandbox_id.to_string());
    std::fs::create_dir(&cgroup_path).unwrap();
    std::fs::write(
        cgroup_path.join("memory.current"),
        (current_mib * BYTES_PER_MIB).to_string(),
    )
    .unwrap();
    std::fs::write(
        cgroup_path.join("memory.max"),
        (maximum_mib * BYTES_PER_MIB).to_string(),
    )
    .unwrap();
}

fn lease(sandbox_id: SandboxId) -> ActiveLeaseMemoryReservation {
    lease_generation(sandbox_id, 1)
}

fn lease_generation(sandbox_id: SandboxId, generation: u64) -> ActiveLeaseMemoryReservation {
    ActiveLeaseMemoryReservation {
        slot_id: 0,
        sandbox_id,
        generation,
        memory_reservation_mib: 8320,
    }
}

#[tokio::test]
async fn low_usage_running_vm_receives_only_configured_growth_reserve() {
    let (_root, sources) = sources(20_000, 20_000);
    let sandbox_id = sandbox_id("019d84bd-280d-7331-99c6-b63377f3a3a2");
    write_cgroup(&sources, sandbox_id, 256, 8320);

    let measurement = MemoryAdmissionConfig {
        reserve_mib: 1024,
        ..Default::default()
    }
    .evaluate_new_allocation(8320, &[lease(sandbox_id)], &sources)
    .await
    .unwrap();

    assert_eq!(measurement.existing_growth_reserve_mib, 1024);
}

#[tokio::test]
async fn running_vm_growth_reserve_is_capped_at_remaining_maximum() {
    let (_root, sources) = sources(20_000, 20_000);
    let sandbox_id = sandbox_id("019d84bd-280d-7331-99c6-b63377f3a3a2");
    write_cgroup(&sources, sandbox_id, 8000, 8320);

    let measurement = MemoryAdmissionConfig {
        reserve_mib: 1024,
        ..Default::default()
    }
    .evaluate_new_allocation(8320, &[lease(sandbox_id)], &sources)
    .await
    .unwrap();

    assert_eq!(measurement.existing_growth_reserve_mib, 320);
}

#[tokio::test]
async fn invisible_active_lease_is_charged_its_persisted_cap() {
    let (_root, sources) = sources(20_000, 20_000);
    let sandbox_id = sandbox_id("019d84bd-280d-7331-99c6-b63377f3a3a2");

    let measurement = MemoryAdmissionConfig {
        reserve_mib: 1024,
        ..Default::default()
    }
    .evaluate_new_allocation(8320, &[lease(sandbox_id)], &sources)
    .await
    .unwrap();

    assert_eq!(measurement.existing_growth_reserve_mib, 8320);
}

#[tokio::test]
async fn lease_committed_after_observation_is_charged_its_persisted_cap() {
    let (_root, sources) = sources(17_663, 17_663);
    let admission = MemoryAdmissionConfig {
        reserve_mib: 1024,
        ..Default::default()
    };
    let observation = admission
        .observe_active_leases(&[], &sources)
        .await
        .unwrap();
    let newly_committed = lease(sandbox_id("019d84bd-280d-7331-99c6-b63377f3a3a2"));

    let error = admission
        .check_new_allocation_at_commit(8320, &observation, &[newly_committed])
        .unwrap_err();

    assert!(matches!(
        error,
        MemoryAdmissionError::InsufficientCapacity {
            existing_growth_reserve_mib: 8320,
            ..
        }
    ));
}

#[tokio::test]
async fn replacement_lease_generation_is_charged_after_observation() {
    let (_root, sources) = sources(17_663, 17_663);
    let admission = MemoryAdmissionConfig {
        reserve_mib: 1024,
        ..Default::default()
    };
    let sandbox_id = sandbox_id("019d84bd-280d-7331-99c6-b63377f3a3a2");
    write_cgroup(&sources, sandbox_id, 8000, 8320);
    let observation = admission
        .observe_active_leases(&[lease_generation(sandbox_id, 1)], &sources)
        .await
        .unwrap();

    for (slot_id, generation) in [(0, 2), (1, 1)] {
        let replacement = ActiveLeaseMemoryReservation {
            slot_id,
            ..lease_generation(sandbox_id, generation)
        };
        let error = admission
            .check_new_allocation_at_commit(8320, &observation, &[replacement])
            .unwrap_err();
        assert!(matches!(
            error,
            MemoryAdmissionError::InsufficientCapacity {
                existing_growth_reserve_mib: 8640,
                ..
            }
        ));
    }
    let increased = ActiveLeaseMemoryReservation {
        memory_reservation_mib: 9320,
        ..lease_generation(sandbox_id, 1)
    };
    assert_eq!(
        admission
            .check_new_allocation_at_commit(8320, &observation, &[increased])
            .unwrap()
            .existing_growth_reserve_mib,
        1320,
    );
}

#[tokio::test]
async fn exact_capacity_boundary_admits_and_one_mib_over_rejects() {
    let (_root, exact_sources) = sources(10_000, 9344);
    let admission = MemoryAdmissionConfig {
        reserve_mib: 1024,
        ..Default::default()
    };

    let exact = admission
        .evaluate_new_allocation(8320, &[], &exact_sources)
        .await
        .unwrap();
    assert_eq!(exact.required_mib, exact.node_memory_total_mib);

    let (_root, over_sources) = sources(10_000, 9343);
    let error = admission
        .evaluate_new_allocation(8320, &[], &over_sources)
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        MemoryAdmissionEvaluationError::Admission(MemoryAdmissionError::InsufficientCapacity {
            required_mib: 10_001,
            ..
        })
    ));
}

#[tokio::test]
async fn malformed_visible_cgroup_falls_back_to_persisted_cap() {
    let (_root, sources) = sources(20_000, 20_000);
    let sandbox_id = sandbox_id("019d84bd-280d-7331-99c6-b63377f3a3a2");
    let cgroup_path = sources.firecracker_cgroup_base.join(sandbox_id.to_string());
    std::fs::create_dir(&cgroup_path).unwrap();
    std::fs::write(cgroup_path.join("memory.current"), "not-a-number\n").unwrap();
    std::fs::write(cgroup_path.join("memory.max"), "8724152320\n").unwrap();

    let measurement = MemoryAdmissionConfig {
        reserve_mib: 1024,
        ..Default::default()
    }
    .evaluate_new_allocation(8320, &[lease(sandbox_id)], &sources)
    .await
    .unwrap();

    assert_eq!(measurement.existing_growth_reserve_mib, 8320);
}

#[tokio::test]
async fn unreadable_meminfo_fails_admission_closed() {
    let root = tempfile::tempdir().unwrap();
    let sources = MemoryAdmissionSources::new(
        root.path().join("missing-meminfo"),
        root.path().join("cgroups"),
    );

    let error = MemoryAdmissionConfig {
        reserve_mib: 1024,
        ..Default::default()
    }
    .evaluate_new_allocation(8320, &[], &sources)
    .await
    .unwrap_err();

    assert!(matches!(
        error,
        MemoryAdmissionEvaluationError::NodeMemory(NodeMemoryCapacityError::Read { .. })
    ));
}

fn lease_reserving(
    sandbox: &str,
    slot_id: u32,
    memory_reservation_mib: u64,
) -> ActiveLeaseMemoryReservation {
    ActiveLeaseMemoryReservation {
        slot_id,
        sandbox_id: sandbox_id(sandbox),
        generation: 1,
        memory_reservation_mib,
    }
}

#[tokio::test]
async fn configured_memory_bound_counts_the_reservations_of_active_leases() {
    // Live memory has ample room, so only the configured bound decides.
    let (_root, sources) = sources(200_000, 200_000);
    let leases = [
        lease_reserving("019d84bd-280d-7331-99c6-b63377f3a3a2", 0, 8320),
        lease_reserving("019d84bd-280d-7331-99c6-b63377f3b4b5", 1, 8320),
    ];
    let admission = MemoryAdmissionConfig {
        reserve_mib: 1024,
        max_configured_memory_mib: Some(24_960),
    };

    admission
        .evaluate_new_allocation(8320, &leases, &sources)
        .await
        .expect("a sandbox that exactly fills the bound is admitted");
    let error = admission
        .evaluate_new_allocation(8321, &leases, &sources)
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            MemoryAdmissionEvaluationError::Admission(
                MemoryAdmissionError::ConfiguredBoundExceeded {
                    configured_memory_mib: 16_640,
                    sandbox_cgroup_memory_mib: 8321,
                    max_configured_memory_mib: 24_960,
                }
            )
        ),
        "{error:?}"
    );
    admission
        .evaluate_new_allocation(16_640, &leases[..1], &sources)
        .await
        .expect("a released lease no longer counts against the bound");
}

#[tokio::test]
async fn without_a_configured_memory_bound_only_live_memory_decides() {
    let (_root, sources) = sources(200_000, 200_000);
    let leases: Vec<_> = [
        "019d84bd-280d-7331-99c6-b63377f3a3a2",
        "019d84bd-280d-7331-99c6-b63377f3b4b5",
        "019d84bd-280d-7331-99c6-b63377f3c5c6",
    ]
    .into_iter()
    .zip(0..)
    .map(|(sandbox, slot_id)| lease_reserving(sandbox, slot_id, 32_768))
    .collect();

    MemoryAdmissionConfig::default()
        .evaluate_new_allocation(32_768, &leases, &sources)
        .await
        .expect("an unset bound never refuses");
}

#[tokio::test]
async fn a_configured_memory_bound_does_not_replace_live_memory_admission() {
    let (_root, sources) = sources(10_000, 4_000);
    let error = MemoryAdmissionConfig {
        reserve_mib: 1024,
        max_configured_memory_mib: Some(1_000_000),
    }
    .evaluate_new_allocation(8320, &[], &sources)
    .await
    .unwrap_err();

    assert!(
        matches!(
            error,
            MemoryAdmissionEvaluationError::Admission(
                MemoryAdmissionError::InsufficientCapacity { .. }
            )
        ),
        "{error:?}"
    );
}

#[tokio::test]
async fn sandbox_memory_capacity_is_total_less_reserve_whatever_is_in_use() {
    let admission = MemoryAdmissionConfig {
        reserve_mib: 1024,
        ..Default::default()
    };
    let (_idle_root, idle) = sources(100_000, 99_000);
    let (_busy_root, busy) = sources(100_000, 10_000);

    assert_eq!(
        admission.sandbox_memory_capacity_mib(&idle).await.unwrap(),
        98_976
    );
    assert_eq!(
        admission.sandbox_memory_capacity_mib(&busy).await.unwrap(),
        98_976
    );
}

#[rstest::rstest]
#[case::unbounded(None, 98_976)]
#[case::bound_below_capacity(Some(65_536), 65_536)]
#[case::bound_above_capacity(Some(200_000), 98_976)]
#[tokio::test]
async fn sandbox_memory_capacity_is_capped_by_the_configured_memory_bound(
    #[case] max_configured_memory_mib: Option<u64>,
    #[case] expected_mib: u64,
) {
    let (_root, sources) = sources(100_000, 50_000);
    let admission = MemoryAdmissionConfig {
        reserve_mib: 1024,
        max_configured_memory_mib,
    };

    assert_eq!(
        admission
            .sandbox_memory_capacity_mib(&sources)
            .await
            .unwrap(),
        expected_mib
    );
}

#[tokio::test]
async fn sandbox_memory_capacity_fails_on_unreadable_meminfo() {
    let root = tempfile::tempdir().unwrap();
    let sources =
        MemoryAdmissionSources::new(root.path().join("missing"), root.path().join("cgroup"));

    assert!(matches!(
        MemoryAdmissionConfig::default()
            .sandbox_memory_capacity_mib(&sources)
            .await,
        Err(NodeMemoryCapacityError::Read { .. })
    ));
}
