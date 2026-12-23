//! Opt-in operator bound on the summed configured vCPUs of a node's sandboxes.
//!
//! Each VM's own `cpu.max` caps what it can use, so the node overcommits CPU
//! by design. This bound caps how far: a new lease is refused when the
//! configured vCPUs of the node's active leases plus its own would exceed
//! `max_configured_vcpus`. It counts configuration, not usage.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard, PoisonError};

use pplx_space_sandbox_model::SandboxId;

use crate::memory_admission::ActiveLeaseMemoryReservation;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct VcpuAdmissionConfig {
    /// `None` is unbounded.
    pub max_configured_vcpus: Option<u32>,
}

impl VcpuAdmissionConfig {
    pub(crate) fn check_new_allocation(
        self,
        configured_vcpus: u64,
        sandbox_vcpus: u32,
    ) -> Result<(), VcpuAdmissionError> {
        let Some(max_configured_vcpus) = self.max_configured_vcpus else {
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
        "node has {configured_vcpus} configured vCPUs; a new sandbox with {sandbox_vcpus} vCPUs would exceed the bound of {max_configured_vcpus}"
    )]
    BoundExceeded {
        configured_vcpus: u64,
        sandbox_vcpus: u32,
        max_configured_vcpus: u32,
    },
}

/// The configured vCPUs charged to each sandbox holding an active lease.
/// Callers hold the node's admission lock across a read and the matching
/// [`Self::record`], so two allocations cannot both fit the last vCPUs.
#[derive(Debug, Default)]
pub(crate) struct VcpuLedger {
    charged: Mutex<HashMap<SandboxId, u32>>,
}

impl VcpuLedger {
    pub(crate) fn record(&self, sandbox_id: SandboxId, vcpus: u32) {
        self.lock().insert(sandbox_id, vcpus);
    }

    pub(crate) fn charge(&self, sandbox_id: SandboxId) -> Option<u32> {
        self.lock().get(&sandbox_id).copied()
    }

    /// Sums the charges of `active_leases` and forgets every other sandbox,
    /// so a released lease frees its vCPUs. A lease this process did not
    /// admit, such as one that predates a restart, is charged its VM cgroup
    /// `cpu.max`, or `default_vcpus` when that cannot be read, and keeps
    /// that charge. A `cpu.max` throttled below the VM's launch budget is
    /// adopted as is: raising it again goes through
    /// `NodeManagerService::admit_resource_charges`, so the throttle frees
    /// nothing the bound does not see.
    pub(crate) async fn configured_vcpus(
        &self,
        active_leases: &[ActiveLeaseMemoryReservation],
        firecracker_cgroup_base: &Path,
        default_vcpus: u32,
    ) -> u64 {
        let known: Vec<(SandboxId, Option<u32>)> = {
            let mut charged = self.lock();
            charged.retain(|id, _| active_leases.iter().any(|lease| &lease.sandbox_id == id));
            active_leases
                .iter()
                .map(|lease| (lease.sandbox_id, charged.get(&lease.sandbox_id).copied()))
                .collect()
        };
        let mut total = 0u64;
        for (sandbox_id, vcpus) in known {
            let vcpus = match vcpus {
                Some(vcpus) => vcpus,
                None => {
                    let adopted =
                        read_cgroup_vcpus(&cgroup_cpu_max(firecracker_cgroup_base, sandbox_id))
                            .await
                            .unwrap_or(default_vcpus);
                    *self.lock().entry(sandbox_id).or_insert(adopted)
                }
            };
            total = total.saturating_add(u64::from(vcpus));
        }
        total
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<SandboxId, u32>> {
        self.charged.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

fn cgroup_cpu_max(firecracker_cgroup_base: &Path, sandbox_id: SandboxId) -> PathBuf {
    firecracker_cgroup_base
        .join(sandbox_id.to_string())
        .join("cpu.max")
}

/// Whole vCPUs of a `cpu.max` of the form `<quota> <period>`. `max`
/// (unlimited) and malformed values read as unknown.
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
