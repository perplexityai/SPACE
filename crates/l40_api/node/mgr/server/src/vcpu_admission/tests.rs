use super::*;

fn lease(sandbox_id: SandboxId) -> ActiveLeaseMemoryReservation {
    ActiveLeaseMemoryReservation {
        slot_id: 0,
        sandbox_id,
        generation: 1,
        memory_reservation_mib: 4224,
    }
}

#[test]
fn a_bound_admits_up_to_and_refuses_past_its_limit() {
    let bounded = VcpuAdmissionConfig {
        max_configured_vcpus: Some(16),
    };
    assert_eq!(bounded.check_new_allocation(12, 4), Ok(()));
    assert_eq!(
        bounded.check_new_allocation(12, 8),
        Err(VcpuAdmissionError::BoundExceeded {
            configured_vcpus: 12,
            sandbox_vcpus: 8,
            max_configured_vcpus: 16,
        })
    );
    assert_eq!(
        VcpuAdmissionConfig::default().check_new_allocation(u64::MAX, u32::MAX),
        Ok(())
    );
}

#[tokio::test]
async fn released_leases_free_their_vcpus_and_adopted_leases_are_charged_their_cgroup() {
    let cgroups = tempfile::tempdir().unwrap();
    let recorded = SandboxId::new();
    let adopted = SandboxId::new();
    let unreadable = SandboxId::new();
    let released = SandboxId::new();
    std::fs::create_dir_all(cgroups.path().join(adopted.to_string())).unwrap();
    std::fs::write(
        cgroups.path().join(adopted.to_string()).join("cpu.max"),
        "800000 100000\n",
    )
    .unwrap();
    let ledger = VcpuLedger::default();
    ledger.record(recorded, 4);
    ledger.record(released, 16);

    let total = ledger
        .configured_vcpus(
            &[lease(recorded), lease(adopted), lease(unreadable)],
            cgroups.path(),
            2,
        )
        .await;

    assert_eq!(total, 4 + 8 + 2);
    // The adopted charge sticks even if the cgroup later changes.
    std::fs::write(
        cgroups.path().join(adopted.to_string()).join("cpu.max"),
        "max 100000\n",
    )
    .unwrap();
    let total = ledger
        .configured_vcpus(&[lease(adopted), lease(released)], cgroups.path(), 2)
        .await;
    assert_eq!(total, 8 + 2, "a released lease's charge must not return");
}
