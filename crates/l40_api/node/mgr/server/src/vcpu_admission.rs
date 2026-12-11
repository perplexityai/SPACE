//! Operator bound on the summed configured vCPUs of a node's sandboxes.
//!
//! Each VM's own `cpu.max` caps what it can use, so the node overcommits CPU
//! by design. This bound caps how far: a new lease is refused when the
//! configured vCPUs of the node's active leases plus its own would exceed
//! `max_configured_vcpus`. It counts configuration, not usage.

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Mutex, PoisonError};

use pplx_space_sandbox_model::SandboxId;

use crate::memory_admission::{ActiveLeaseMemoryReservation, MemoryAdmissionSources};

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct VcpuAdmissionConfig {
    /// Most configured vCPUs the node's active leases may sum to. 0 is
    /// unbounded.
    pub max_configured_vcpus: u32,
}

impl VcpuAdmissionConfig {
    pub fn bound(self) -> Option<u32> {
        (self.max_configured_vcpus > 0).then_some(self.max_configured_vcpus)
    }

    /// Refuses `sandbox_vcpus` more when the node would exceed the bound.
    /// An unbounded config admits everything.
    pub(crate) fn check_new_allocation(
        self,
        configured_vcpus: u64,
        sandbox_vcpus: u32,
    ) -> Result<(), VcpuAdmissionError> {
        let Some(max_configured_vcpus) = self.bound() else {
            return Ok(());
        };
        if configured_vcpus.saturating_add(u64::from(sandbox_vcpus))
            > u64::from(max_configured_vcpus)
        {
            return Err(VcpuAdmissionError::BoundExceeded {
                configured_vcpus,
                sandbox_vcpus,
                max_configured_vcpus,
            });
        }
        Ok(())
    }
}

#[derive(Debug, Eq, PartialEq, thiserror::Error)]
pub enum VcpuAdmissionError {
    #[error(
        "node has {configured_vcpus} configured vCPUs; a new sandbox with {sandbox_vcpus} vCPUs would exceed the configured-vCPU bound of {max_configured_vcpus}"
    )]
    BoundExceeded {
        configured_vcpus: u64,
        sandbox_vcpus: u32,
        max_configured_vcpus: u32,
    },
}

/// The configured vCPUs this process admitted, per sandbox. Only sandboxes
/// with an active lease count, so releasing a lease frees its vCPUs.
#[derive(Debug, Default)]
pub(crate) struct VcpuLedger {
    charged: Mutex<HashMap<SandboxId, u32>>,
}

impl VcpuLedger {
    pub(crate) fn record(&self, sandbox_id: SandboxId, vcpus: u32) {
        self.lock().insert(sandbox_id, vcpus);
    }

    /// Charges a launched sandbox the larger of its current charge and
    /// `cgroup_vcpus`, its VM cgroup `cpu.max` read after launch, or
    /// `requested_vcpus` when that could not be read. A launch never lowers a
    /// charge, because an adopted VM can have been throttled below its launch
    /// count and later raised back. A lease whose `Allocate` charge exceeds
    /// what its VM got, such as one from a sandbox-manager that sends no
    /// count, stays overcharged until it is released.
    pub(crate) fn charge_launch(
        &self,
        sandbox_id: SandboxId,
        cgroup_vcpus: Option<u32>,
        requested_vcpus: u32,
    ) {
        let launched = cgroup_vcpus.unwrap_or(requested_vcpus);
        let mut charged = self.lock();
        let charge = charged.entry(sandbox_id).or_insert(launched);
        *charge = (*charge).max(launched);
    }

    /// Drops sandboxes that no longer hold an active lease. Callers hold the
    /// admission lock, so no lease can be claimed between the read of
    /// `active_leases` and this prune.
    pub(crate) fn retain_active(&self, active_leases: &[ActiveLeaseMemoryReservation]) {
        self.lock().retain(|sandbox_id, _| {
            active_leases
                .iter()
                .any(|lease| &lease.sandbox_id == sandbox_id)
        });
    }

    /// Sums the configured vCPUs of `active_leases`. A lease this process
    /// did not admit, such as one that predates a restart, is charged its VM
    /// cgroup `cpu.max`, or `default_vcpus` when that cannot be read, and
    /// keeps that charge so later calls do not read the cgroup again.
    pub(crate) async fn configured_vcpus(
        &self,
        active_leases: &[ActiveLeaseMemoryReservation],
        sources: &MemoryAdmissionSources,
        default_vcpus: u32,
    ) -> u64 {
        let charged: Vec<(SandboxId, Option<u32>)> = {
            let charged = self.lock();
            active_leases
                .iter()
                .map(|lease| (lease.sandbox_id, charged.get(&lease.sandbox_id).copied()))
                .collect()
        };
        let mut total = 0u64;
        for (sandbox_id, vcpus_known) in charged {
            let vcpus = match vcpus_known {
                Some(vcpus) => vcpus,
                None => read_cgroup_vcpus(&cgroup_cpu_max(sources, sandbox_id))
                    .await
                    .unwrap_or(default_vcpus),
            };
            if vcpus_known.is_none() {
                self.lock().entry(sandbox_id).or_insert(vcpus);
            }
            total = total.saturating_add(u64::from(vcpus));
        }
        total
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<SandboxId, u32>> {
        self.charged.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

fn cgroup_cpu_max(sources: &MemoryAdmissionSources, sandbox_id: SandboxId) -> std::path::PathBuf {
    sources
        .firecracker_cgroup_base()
        .join(sandbox_id.to_string())
        .join("cpu.max")
}

/// Whole vCPUs of `sandbox_id`'s VM cgroup `cpu.max`, or `None` when it cannot
/// be read or is unlimited.
pub(crate) async fn vm_cgroup_vcpus(
    sources: &MemoryAdmissionSources,
    sandbox_id: SandboxId,
) -> Option<u32> {
    read_cgroup_vcpus(&cgroup_cpu_max(sources, sandbox_id)).await
}

/// Reads whole vCPUs from a `cpu.max` of the form `<quota> <period>`.
/// `max` (unlimited) and malformed values read as unknown.
async fn read_cgroup_vcpus(path: &Path) -> Option<u32> {
    let contents = tokio::fs::read_to_string(path).await.ok()?;
    let mut fields = contents.split_whitespace();
    let quota = fields.next()?.parse::<u64>().ok()?;
    let period = fields.next()?.parse::<u64>().ok()?;
    if period == 0 || fields.next().is_some() {
        return None;
    }
    u32::try_from(quota.div_ceil(period)).ok()
}

#[cfg(test)]
mod tests;
