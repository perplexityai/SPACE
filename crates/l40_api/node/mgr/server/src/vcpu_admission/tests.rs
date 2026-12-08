use std::str::FromStr;

use super::*;

const DEFAULT_VCPUS: u32 = 2;

fn sandbox_id(index: u8) -> SandboxId {
    SandboxId::from_str(&format!("00000000-0000-4000-8000-0000000000{index:02x}")).unwrap()
}

fn lease(sandbox_id: SandboxId) -> ActiveLeaseMemoryReservation {
    ActiveLeaseMemoryReservation {
        slot_id: 0,
        sandbox_id,
        generation: 1,
        memory_reservation_mib: 8320,
    }
}

fn sources() -> (tempfile::TempDir, MemoryAdmissionSources) {
    let root = tempfile::tempdir().unwrap();
    let cgroup_base = root.path().join("cgroups");
    std::fs::create_dir(&cgroup_base).unwrap();
    let sources = MemoryAdmissionSources::new(root.path().join("meminfo"), cgroup_base);
    (root, sources)
}

fn write_cpu_max(sources: &MemoryAdmissionSources, sandbox_id: SandboxId, cpu_max: &str) {
    let path = sources
        .firecracker_cgroup_base()
        .join(sandbox_id.to_string());
    std::fs::create_dir_all(&path).unwrap();
    std::fs::write(path.join("cpu.max"), cpu_max).unwrap();
}

fn bounded(max_configured_vcpus: u32) -> VcpuAdmissionConfig {
    VcpuAdmissionConfig {
        max_configured_vcpus,
    }
}

#[test]
fn bound_admits_exactly_at_the_limit_and_refuses_one_over() {
    assert_eq!(bounded(64).check_new_allocation(48, 16), Ok(()));
    assert_eq!(
        bounded(64).check_new_allocation(49, 16),
        Err(VcpuAdmissionError::BoundExceeded {
            configured_vcpus: 49,
            sandbox_vcpus: 16,
            max_configured_vcpus: 64,
        })
    );
}

#[test]
fn unset_bound_admits_everything() {
    let config = VcpuAdmissionConfig::default();
    assert_eq!(config.bound(), None);
    assert_eq!(config.check_new_allocation(u64::MAX, u32::MAX), Ok(()));
}

#[tokio::test]
async fn releasing_a_lease_frees_its_vcpus() {
    let (_root, sources) = sources();
    let ledger = VcpuLedger::default();
    let (first, second) = (sandbox_id(1), sandbox_id(2));
    ledger.record(first, 16);
    ledger.record(second, 8);
    let both = [lease(first), lease(second)];
    let configured = ledger
        .configured_vcpus(&both, &sources, DEFAULT_VCPUS)
        .await;
    assert_eq!(configured, 24);
    assert!(bounded(32).check_new_allocation(configured, 16).is_err());

    let remaining = [lease(second)];
    ledger.retain_active(&remaining);
    let configured = ledger
        .configured_vcpus(&remaining, &sources, DEFAULT_VCPUS)
        .await;
    assert_eq!(configured, 8);
    assert_eq!(bounded(32).check_new_allocation(configured, 16), Ok(()));
    // A released sandbox re-admitted on a new lease is charged afresh, not
    // with the vCPUs of its previous lease.
    assert_eq!(
        ledger
            .configured_vcpus(&[lease(first), lease(second)], &sources, DEFAULT_VCPUS)
            .await,
        8 + u64::from(DEFAULT_VCPUS)
    );
}

#[tokio::test]
async fn leases_admitted_before_a_restart_are_charged_their_cgroup_cpu_max() {
    let (_root, sources) = sources();
    let ledger = VcpuLedger::default();
    let launched = sandbox_id(1);
    let fractional = sandbox_id(2);
    let unlimited = sandbox_id(3);
    let unlaunched = sandbox_id(4);
    write_cpu_max(&sources, launched, "1600000 100000\n");
    write_cpu_max(&sources, fractional, "150000 100000\n");
    write_cpu_max(&sources, unlimited, "max 100000\n");
    let active = [
        lease(launched),
        lease(fractional),
        lease(unlimited),
        lease(unlaunched),
    ];
    assert_eq!(
        ledger
            .configured_vcpus(&active, &sources, DEFAULT_VCPUS)
            .await,
        16 + 2 + u64::from(DEFAULT_VCPUS) * 2
    );
    write_cpu_max(&sources, launched, "200000 100000\n");
    assert_eq!(
        ledger
            .configured_vcpus(&active, &sources, DEFAULT_VCPUS)
            .await,
        16 + 2 + u64::from(DEFAULT_VCPUS) * 2,
        "a recovered charge is kept, not read again"
    );
}

#[tokio::test]
async fn an_unreadable_cgroup_at_launch_charges_the_larger_of_charge_and_request() {
    let (_root, sources) = sources();
    let ledger = VcpuLedger::default();
    let recovered = sandbox_id(1);
    let admitted = sandbox_id(2);
    let active = [lease(recovered), lease(admitted)];
    ledger.record(admitted, 8);
    // Recovered after a restart with no cgroup: charged the node default.
    assert_eq!(
        ledger
            .configured_vcpus(&active, &sources, DEFAULT_VCPUS)
            .await,
        u64::from(DEFAULT_VCPUS) + 8
    );

    ledger.recharge_from_cgroup(recovered, &sources, 6).await;
    ledger.recharge_from_cgroup(admitted, &sources, 4).await;
    assert_eq!(
        ledger
            .configured_vcpus(&active, &sources, DEFAULT_VCPUS)
            .await,
        6 + 8
    );
}
