//! Whether the host KVM can advance the guest wall clock when a Firecracker
//! snapshot is restored (`clock_realtime`).
//!
//! Firecracker refuses `clock_realtime: true` on `PUT /snapshot/load` when the
//! snapshot's KVM clock state lacks `KVM_CLOCK_REALTIME`, and the kernel only
//! sets that flag for hosts with a stable TSC and a usable wall clock — which
//! virtualized hosts may not provide. A failed load leaves the Firecracker
//! process unusable, so the node probes the host and caches a successful
//! answer instead of discovering it per restore.

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
mod imp {
    use std::sync::OnceLock;

    static HOST_SUPPORT: OnceLock<bool> = OnceLock::new();

    /// Whether Firecracker snapshot restores on this host may request
    /// `clock_realtime: true`. `false` means restores omit the flag and the
    /// guest wall clock lags by the suspension time; the monotonic clock is
    /// unaffected either way.
    pub fn host_supports_clock_realtime() -> bool {
        probe_or_fallback(&HOST_SUPPORT, probe_host)
    }

    pub(super) fn probe_or_fallback(
        cache: &OnceLock<bool>,
        probe: impl FnOnce() -> Result<bool, kvm_ioctls::Error>,
    ) -> bool {
        if let Some(supported) = cache.get() {
            return *supported;
        }
        match probe() {
            // Only a successful probe is cached: a transient error (for
            // example `/dev/kvm` momentarily unavailable) must not disable
            // `clock_realtime` for the node's whole lifetime.
            Ok(supported) => {
                let _ = cache.set(supported);
                supported
            }
            Err(error) => {
                tracing::warn!(
                    %error,
                    "could not probe host KVM clock; this restore omits \
                     clock_realtime and the next one retries the probe"
                );
                false
            }
        }
    }

    pub(super) fn probe_host() -> Result<bool, kvm_ioctls::Error> {
        let kvm = kvm_ioctls::Kvm::new()?;
        let vm = kvm.create_vm()?;
        // KVM reports KVM_CLOCK_REALTIME only after the VM has processed the
        // first vCPU's master-clock update. Entering KVM_RUN services that
        // request even when the memoryless probe vCPU then fails to run a
        // guest instruction, so the exit or error itself carries no signal.
        let mut vcpu = vm.create_vcpu(0)?;
        let _ = vcpu.run();
        let clock = vm.get_clock()?;
        Ok(clock.flags & kvm_bindings::KVM_CLOCK_REALTIME != 0)
    }
}

#[cfg(not(all(target_os = "linux", target_arch = "x86_64")))]
mod imp {
    /// Firecracker only accepts `clock_realtime` on x86_64 Linux, and KVM
    /// exists only on Linux; every other target omits the flag.
    pub fn host_supports_clock_realtime() -> bool {
        false
    }
}

pub use imp::host_supports_clock_realtime;

#[cfg(test)]
mod tests;
