#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[test]
fn failed_probe_is_retried_and_success_is_cached() {
    use super::imp::probe_or_fallback;
    use std::cell::Cell;
    use std::sync::OnceLock;

    let cache = OnceLock::new();
    assert!(!probe_or_fallback(&cache, || {
        Err(kvm_ioctls::Error::new(libc::EIO))
    }));
    assert!(cache.get().is_none());

    assert!(probe_or_fallback(&cache, || Ok(true)));
    assert_eq!(cache.get(), Some(&true));

    let probes = Cell::new(0);
    assert!(probe_or_fallback(&cache, || {
        probes.set(probes.get() + 1);
        Ok(false)
    }));
    assert_eq!(probes.get(), 0);
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[test]
fn probe_reads_clock_after_vcpu_run() {
    use super::imp::probe_host;

    fn independent_clock_after_vcpu_run() -> Result<bool, kvm_ioctls::Error> {
        let kvm = kvm_ioctls::Kvm::new()?;
        let vm = kvm.create_vm()?;
        let mut vcpu = vm.create_vcpu(0)?;
        let _ = vcpu.run();
        let clock = vm.get_clock()?;
        Ok(clock.flags & kvm_bindings::KVM_CLOCK_REALTIME != 0)
    }

    let supported = match independent_clock_after_vcpu_run() {
        Ok(supported) => supported,
        Err(error) => {
            eprintln!("SPACE-TEST-DEP-SKIP: KVM vCPU clock probe unavailable: {error}");
            return;
        }
    };
    if !supported {
        eprintln!(
            "skipping probe_reads_clock_after_vcpu_run: host KVM clock does not report KVM_CLOCK_REALTIME"
        );
        return;
    }

    assert!(probe_host().expect("the independent vCPU probe already proved KVM is available"));
}
