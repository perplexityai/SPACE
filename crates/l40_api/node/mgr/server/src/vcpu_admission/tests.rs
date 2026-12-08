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

#[test]
fn a_launch_raises_but_never_lowers_a_charge() {
    let ledger = VcpuLedger::default();
    let throttled = sandbox_id(1);
    let undercharged = sandbox_id(2);
    let unreadable = sandbox_id(3);
    let unknown = sandbox_id(4);
    let unreadable_larger = sandbox_id(5);
    ledger.record(throttled, 8);
    ledger.record(unreadable_larger, 8);
    ledger.record(undercharged, DEFAULT_VCPUS);
    ledger.record(unreadable, DEFAULT_VCPUS);

    ledger.charge_launch(throttled, Some(2), 2);
    ledger.charge_launch(undercharged, Some(8), DEFAULT_VCPUS);
    ledger.charge_launch(unreadable, None, 6);
    ledger.charge_launch(unknown, None, 4);
    ledger.charge_launch(unreadable_larger, None, 4);

    let charged = ledger.lock();
    assert_eq!(charged[&throttled], 8, "a throttled VM keeps its charge");
    assert_eq!(charged[&undercharged], 8);
    assert_eq!(
        charged[&unreadable], 6,
        "an unreadable cgroup charges the request"
    );
    assert_eq!(charged[&unknown], 4);
    assert_eq!(
        charged[&unreadable_larger], 8,
        "an unreadable cgroup does not lower a larger charge"
    );
}
