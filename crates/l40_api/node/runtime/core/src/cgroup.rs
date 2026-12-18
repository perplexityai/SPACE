/// Cgroup v2 management for per-sandbox resource limits.
///
/// Node-manager launches sidecars in `/sys/fs/cgroup/space/sbx-{id}/`.
/// Firecracker jailer creates the VM cgroup at `/sys/fs/cgroup/space/{id}/`.
/// The parent `/sys/fs/cgroup/space/` is created at provisioning time
/// (06-sysctl.sh) with controllers already enabled.
use std::fs;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};

use pplx_space_cgroup_v2::cpuset::read_cpu_list_count;
use pplx_space_cgroup_v2::occupancy::{
    cgroup_is_quiescent, cgroup_populated, cgroup_process_ids, cgroup_process_ids_result,
    cgroup_task_ids_result, read_cgroup_populated,
};
use pplx_space_cgroup_v2::removal::{remove_child_cgroups, request_cgroup_kill};
use pplx_space_execution_spec::VcpuCount;
use pplx_space_sandbox_model::SandboxId;

use crate::cgroup_paths::{CGROUP_BASE, jailer_cgroup_path};
pub const DEFAULT_VCPU_COUNT: u32 = 2;
pub const DEFAULT_SANDBOX_GUEST_MEMORY_MAX_MIB: u64 = 8192;
pub use pplx_space_sandbox_model::{
    DEFAULT_SANDBOX_MEMORY_HEADROOM_MIB, sandbox_memory_headroom_for_guest_mib,
};
pub const DEFAULT_MEMORY_MAX_MIB: u64 =
    DEFAULT_SANDBOX_GUEST_MEMORY_MAX_MIB + DEFAULT_SANDBOX_MEMORY_HEADROOM_MIB;
pub const MIN_PARENT_MEMORY_RESERVE_MIB: u64 = 1024;
pub const DEFAULT_PARENT_CPU_RESERVED_COUNT: u32 = 2;
const MIB_BYTES: u64 = 1024 * 1024;
const CGROUP_CPU_PERIOD_US: u64 = 100_000;

#[derive(Clone, Copy, Debug, Default)]
pub struct CgroupCleanupReport {
    pub paths_present: usize,
    pub paths_removed: usize,
    pub attempts: usize,
    pub cgroup_kill_requests: usize,
    pub killed_pids: usize,
    pub child_cgroups_removed: usize,
}

#[derive(Debug, thiserror::Error)]
#[error("failed to remove cgroup {path}: {source}")]
pub struct CgroupRemovalError {
    path: PathBuf,
    #[source]
    source: std::io::Error,
}

#[derive(Clone, Copy)]
pub enum CgroupScope {
    Sandbox,
    Firecracker,
}

impl CgroupScope {
    fn paths(self, sandbox_id: SandboxId) -> Vec<PathBuf> {
        match self {
            Self::Sandbox => sandbox_cgroup_paths(&sandbox_id.to_string()).to_vec(),
            Self::Firecracker => vec![jailer_cgroup_path(&sandbox_id.to_string())],
        }
    }
}

#[derive(Debug)]
pub enum CgroupRemovalOutcome {
    Removed(CgroupCleanupReport),
    Busy {
        path: PathBuf,
        observation: CgroupBusyObservation,
    },
}

#[derive(Debug, thiserror::Error)]
pub enum CgroupBusyObservation {
    #[error(
        "still populated (direct processes={processes:?}, threads={threads:?}, children={children:?})"
    )]
    Populated {
        processes: Option<usize>,
        threads: Option<usize>,
        children: Option<usize>,
    },
    #[error("removal pending: {0}")]
    Removal(std::io::Error),
}

/// One termination attempt under the caller's execution fence. The async
/// supervisor owns the deadline and waits between attempts without retaining
/// a blocking thread or blocking-work permit.
pub fn try_terminate_sandbox_cgroups(
    sandbox_id: SandboxId,
    scope: CgroupScope,
) -> Result<CgroupRemovalOutcome, CgroupRemovalError> {
    try_terminate_cgroup_paths(&scope.paths(sandbox_id))
}

fn try_terminate_cgroup_paths(
    paths: &[PathBuf],
) -> Result<CgroupRemovalOutcome, CgroupRemovalError> {
    let mut report = CgroupCleanupReport::default();
    // Signal every selected tree before observing any. SIGKILL delivery is not
    // proof of exit: teardown can outlive the last cgroup.procs entry.
    for path in paths {
        if request_cgroup_kill(path) {
            report.cgroup_kill_requests += 1;
        } else {
            report.killed_pids += kill_cgroup_processes(path);
        }
    }
    let mut pending = None;
    for path in paths {
        let quiet = cgroup_is_quiescent(path).map_err(|source| CgroupRemovalError {
            path: path.clone(),
            source,
        })?;
        if !quiet {
            pending = Some(CgroupRemovalOutcome::Busy {
                path: path.clone(),
                // These racy diagnostics never substitute for cgroup.events.
                observation: CgroupBusyObservation::Populated {
                    processes: cgroup_task_ids_result(path, "cgroup.procs")
                        .ok()
                        .map(|ids| ids.len()),
                    threads: cgroup_task_ids_result(path, "cgroup.threads")
                        .ok()
                        .map(|ids| ids.len()),
                    children: fs::read_dir(path)
                        .and_then(|mut entries| {
                            entries.try_fold(0, |count, entry| {
                                Ok(count + usize::from(entry?.file_type()?.is_dir()))
                            })
                        })
                        .ok(),
                },
            });
            continue;
        }
        match remove_cgroup_path(path) {
            Ok(path_report) => report.include(path_report),
            Err(error)
                if error.source.raw_os_error() == Some(libc::EBUSY)
                    || error.source.kind() == std::io::ErrorKind::Interrupted =>
            {
                pending = Some(CgroupRemovalOutcome::Busy {
                    path: error.path,
                    observation: CgroupBusyObservation::Removal(error.source),
                });
            }
            Err(error) => return Err(error),
        }
    }
    Ok(pending.unwrap_or(CgroupRemovalOutcome::Removed(report)))
}

impl CgroupCleanupReport {
    fn include(&mut self, path: CgroupPathCleanupReport) {
        self.paths_present += usize::from(path.present);
        self.paths_removed += usize::from(path.removed);
        self.attempts += path.attempts;
        self.cgroup_kill_requests += path.cgroup_kill_requests;
        self.killed_pids += path.killed_pids;
        self.child_cgroups_removed += path.child_cgroups_removed;
    }
}

#[derive(Default)]
struct CgroupPathCleanupReport {
    present: bool,
    removed: bool,
    attempts: usize,
    cgroup_kill_requests: usize,
    killed_pids: usize,
    child_cgroups_removed: usize,
}

pub struct CgroupCreateResult {
    pub created: bool,
}

pub struct ParentCpuLimit {
    pub reserved_count: u32,
    pub cpu_max: String,
}

pub struct ParentMemoryLimit {
    pub host_memory_bytes: u64,
    pub reserve_bytes: u64,
    pub memory_max: String,
    pub memory_swap_max: String,
}

#[derive(Debug, thiserror::Error)]
pub enum ParentMemoryLimitError {
    #[error("failed to read /proc/meminfo: {0}")]
    ReadMeminfo(#[source] std::io::Error),
    #[error("/proc/meminfo has a missing, invalid, or too small MemTotal in kB")]
    InvalidMemTotal,
    #[error("parent memory reserve {reserve_mib} MiB must be at least {min_mib} MiB")]
    ReserveBelowMinimum { reserve_mib: u64, min_mib: u64 },
    #[error(
        "parent memory reserve {reserve_mib} MiB leaves less than 1 MiB of {host_memory_bytes} bytes host memory"
    )]
    ReserveExceedsHostMemory {
        reserve_mib: u64,
        host_memory_bytes: u64,
    },
    #[error("failed to write {path}: {source}")]
    Write {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
}

#[derive(Debug, thiserror::Error)]
pub enum CgroupUpdateError {
    #[error("cgroup not found: {0}")]
    NotFound(PathBuf),
    #[error("{0}")]
    Invalid(String),
    #[error("failed to read {path}: {source}")]
    Read {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to write {path}: {source}")]
    Write {
        path: String,
        #[source]
        source: std::io::Error,
    },
    /// The update would put a running VM's memory limit below the one it
    /// runs under. The guest keeps the memory it booted with and can touch
    /// all of it, so the lower limit would get the VM's process killed.
    #[error(
        "memory.max of {requested_mib} MiB is below the running VM's {current_mib} MiB; \
         a running sandbox's memory can only be raised"
    )]
    MemoryBelowCurrentLimit {
        requested_mib: u64,
        current_mib: u64,
    },
}

/// Default resource limits for a sandbox cgroup.
#[derive(Clone)]
pub struct CgroupLimits {
    /// cpu.max value, e.g. "200000 100000" for 2 vCPUs
    pub cpu_max: String,
    /// memory.max in bytes
    pub memory_max: u64,
    /// pids.max
    pub pids_max: u32,
    /// cpu.weight, when set; unset keeps the kernel default (100).
    pub cpu_weight: Option<u32>,
}

impl Default for CgroupLimits {
    fn default() -> Self {
        Self {
            cpu_max: format!("{} 100000", u64::from(DEFAULT_VCPU_COUNT) * 100_000),
            memory_max: DEFAULT_MEMORY_MAX_MIB * MIB_BYTES,
            pids_max: 256,
            cpu_weight: None,
        }
    }
}

impl CgroupLimits {
    /// Recover the integer CPU budget from the exact limits passed to jailer.
    /// This is a scheduling ceiling, not a statement about guest topology.
    pub fn cpu_budget(&self) -> Result<VcpuCount, CgroupUpdateError> {
        parse_cpu_budget(&self.cpu_max)
    }
}

fn parse_cpu_budget(cpu_max: &str) -> Result<VcpuCount, CgroupUpdateError> {
    let invalid = || CgroupUpdateError::Invalid("invalid resolved launch CPU budget".into());
    let (quota, period) = cpu_max.split_once(' ').ok_or_else(invalid)?;
    let quota: u64 = quota.parse().map_err(|_| invalid())?;
    let period: u64 = period.parse().map_err(|_| invalid())?;
    if period == 0 || !quota.is_multiple_of(period) {
        return Err(invalid());
    }
    let count = u32::try_from(quota / period).map_err(|_| invalid())?;
    VcpuCount::try_from_u32(count).map_err(|_| invalid())
}

impl CgroupLimits {
    /// Build limits from LaunchJailer request fields.
    pub fn from_request(
        vcpu_count: Option<u32>,
        memory_mib: Option<u64>,
        pids_max: Option<u32>,
    ) -> Self {
        let defaults = Self::default();
        let cpu_max = if let Some(vcpu_count) = vcpu_count {
            format!("{} 100000", vcpu_count as u64 * 100_000)
        } else {
            defaults.cpu_max
        };
        let memory_max = if let Some(memory_mib) = memory_mib {
            memory_mib * MIB_BYTES
        } else {
            defaults.memory_max
        };
        let pids_max = if let Some(pids_max) = pids_max {
            pids_max
        } else {
            defaults.pids_max
        };
        Self {
            cpu_max,
            memory_max,
            pids_max,
            cpu_weight: None,
        }
    }

    /// Add a request's opt-in `cpu.weight`.
    pub fn with_cpu_weight(mut self, cpu_weight: Option<u32>) -> Self {
        self.cpu_weight = cpu_weight;
        self
    }
}

/// Inclusive range cgroup v2 accepts for `cpu.weight`.
pub const CPU_WEIGHT_RANGE: std::ops::RangeInclusive<u32> = 1..=10_000;

/// `cpu.weight` proportional to `vcpu_count`: `weight_per_vcpu` per vCPU,
/// within [`CPU_WEIGHT_RANGE`]. With 100 per vCPU a 1-vCPU VM keeps the
/// kernel default and an 8-vCPU VM gets 8x its share under contention; a
/// VM's cpu.max still caps it either way.
pub fn sandbox_cpu_weight(vcpu_count: u32, weight_per_vcpu: u32) -> u32 {
    vcpu_count
        .saturating_mul(weight_per_vcpu)
        .clamp(*CPU_WEIGHT_RANGE.start(), *CPU_WEIGHT_RANGE.end())
}

pub fn default_parent_cpu_reserved_count() -> u32 {
    let available = parent_effective_cpu_count().unwrap_or(DEFAULT_PARENT_CPU_RESERVED_COUNT);
    if available >= 64 {
        DEFAULT_PARENT_CPU_RESERVED_COUNT
    } else if available >= 8 {
        1
    } else {
        0
    }
}

pub fn apply_parent_cpu_reservation(reserved_count: u32) -> Result<ParentCpuLimit, String> {
    let cpu_max = parent_cpu_max_value(reserved_count);
    write_cgroup_file(CGROUP_BASE, "cpu.max", &cpu_max)?;
    Ok(ParentCpuLimit {
        reserved_count,
        cpu_max,
    })
}

pub fn sandbox_guest_memory_max_mib(sandbox_cgroup_memory_mib: u64) -> Option<u64> {
    sandbox_guest_memory_max_scaled_mib(
        sandbox_cgroup_memory_mib,
        DEFAULT_SANDBOX_MEMORY_HEADROOM_MIB,
        None,
    )
}

/// Largest guest RAM whose headroom (see
/// [`sandbox_memory_headroom_for_guest_mib`]) fits in
/// `sandbox_cgroup_memory_mib`, or `None` when the cgroup cannot hold the
/// fixed headroom.
pub fn sandbox_guest_memory_max_scaled_mib(
    sandbox_cgroup_memory_mib: u64,
    fixed_headroom_mib: u64,
    guest_mib_per_headroom_mib: Option<NonZeroU64>,
) -> Option<u64> {
    let available_mib = sandbox_cgroup_memory_mib.checked_sub(fixed_headroom_mib)?;
    let Some(per_mib) = guest_mib_per_headroom_mib else {
        return Some(available_mib);
    };
    // The largest `guest` with `guest + ceil(guest / k) <= available` is
    // `floor(available * k / (k + 1))`.
    let per_mib = u128::from(per_mib.get());
    let guest_mib = u128::from(available_mib) * per_mib / (per_mib + 1);
    Some(u64::try_from(guest_mib).unwrap_or(u64::MAX))
}

pub fn sandbox_cgroup_total_memory_mib(
    sandbox_cgroup_memory_mib: u64,
    max_slots: u32,
) -> Option<u64> {
    sandbox_cgroup_memory_mib.checked_mul(u64::from(max_slots))
}

/// Cap aggregate sandbox memory below host RAM, rounded down to MiB,
/// independently of slot count and individual limits so overcommit remains possible.
///
/// When `reserve_mib` is `None`, reserves 10% of host RAM (rounded up).
/// When `Some`, reserves that exact amount in MiB after enforcing
/// [`MIN_PARENT_MEMORY_RESERVE_MIB`].
pub fn apply_parent_memory_limit(
    reserve_mib: Option<u64>,
) -> Result<ParentMemoryLimit, ParentMemoryLimitError> {
    let meminfo =
        fs::read_to_string("/proc/meminfo").map_err(ParentMemoryLimitError::ReadMeminfo)?;
    apply_parent_memory_limit_at(Path::new(CGROUP_BASE), &meminfo, reserve_mib)
}

fn apply_parent_memory_limit_at(
    cgroup_path: &Path,
    meminfo: &str,
    reserve_mib: Option<u64>,
) -> Result<ParentMemoryLimit, ParentMemoryLimitError> {
    if let Some(reserve_mib) = reserve_mib
        && reserve_mib < MIN_PARENT_MEMORY_RESERVE_MIB
    {
        return Err(ParentMemoryLimitError::ReserveBelowMinimum {
            reserve_mib,
            min_mib: MIN_PARENT_MEMORY_RESERVE_MIB,
        });
    }
    let host_memory_bytes = meminfo
        .lines()
        .find_map(|line| line.strip_prefix("MemTotal:"))
        .and_then(|value| {
            let mut fields = value.split_whitespace();
            let kib = fields.next()?.parse::<u64>().ok()?;
            if fields.next()? != "kB" || fields.next().is_some() {
                return None;
            }
            kib.checked_mul(1024).filter(|bytes| *bytes > 0)
        })
        .ok_or(ParentMemoryLimitError::InvalidMemTotal)?;
    let (reserve_bytes, memory_max_bytes) = match reserve_mib {
        None => {
            // Reserve a rounded-up tenth to floor the 90% cap without overflowing.
            let reserve_bytes = host_memory_bytes.div_ceil(10);
            let memory_max_bytes = (host_memory_bytes - reserve_bytes) / MIB_BYTES * MIB_BYTES;
            // MiB alignment avoids the kernel rounding an unaligned limit upward.
            if memory_max_bytes == 0 {
                return Err(ParentMemoryLimitError::InvalidMemTotal);
            }
            (reserve_bytes, memory_max_bytes)
        }
        Some(reserve_mib) => {
            let reserve_bytes = reserve_mib.checked_mul(MIB_BYTES).ok_or(
                ParentMemoryLimitError::ReserveExceedsHostMemory {
                    reserve_mib,
                    host_memory_bytes,
                },
            )?;
            // MiB alignment avoids the kernel rounding an unaligned limit upward.
            let memory_max_bytes = host_memory_bytes
                .checked_sub(reserve_bytes)
                .map(|remaining| remaining / MIB_BYTES * MIB_BYTES)
                .filter(|bytes| *bytes > 0)
                .ok_or(ParentMemoryLimitError::ReserveExceedsHostMemory {
                    reserve_mib,
                    host_memory_bytes,
                })?;
            (reserve_bytes, memory_max_bytes)
        }
    };
    let memory_max = memory_max_bytes.to_string();
    let memory_swap_max = "0".to_string();

    for (file, value) in [
        ("memory.max", &memory_max),
        ("memory.swap.max", &memory_swap_max),
    ] {
        let path = cgroup_path.join(file);
        fs::write(&path, value).map_err(|source| ParentMemoryLimitError::Write { path, source })?;
    }

    Ok(ParentMemoryLimit {
        host_memory_bytes,
        reserve_bytes,
        memory_max,
        memory_swap_max,
    })
}

fn parent_cpu_max_value(reserved_count: u32) -> String {
    if reserved_count == 0 {
        return format!("max {CGROUP_CPU_PERIOD_US}");
    }
    let available = parent_effective_cpu_count().unwrap_or(reserved_count.saturating_add(1));
    let sandbox_cpu_count = available.saturating_sub(reserved_count).max(1);
    format!(
        "{} {CGROUP_CPU_PERIOD_US}",
        u64::from(sandbox_cpu_count) * CGROUP_CPU_PERIOD_US
    )
}

fn parent_effective_cpu_count() -> Option<u32> {
    read_cpu_list_count(&format!("{CGROUP_BASE}/cpuset.cpus.effective"))
        .or_else(|| read_cpu_list_count("/sys/devices/system/cpu/online"))
        .or_else(|| {
            std::thread::available_parallelism()
                .ok()
                .and_then(|count| u32::try_from(count.get()).ok())
        })
}

/// Create a cgroup for a sandbox and set resource limits.
/// Returns whether this call created the cgroup.
pub fn create_cgroup(
    sandbox_id: &SandboxId,
    limits: &CgroupLimits,
) -> Result<CgroupCreateResult, String> {
    create_cgroup_at(&sidecar_cgroup_path(sandbox_id), limits)
}

/// Create the VM resource domain for adapters that do not have an external jailer.
/// The caller must hold the execution fence and prove that no VM remains in it.
pub fn create_vm_cgroup(
    sandbox_id: &SandboxId,
    limits: &CgroupLimits,
) -> Result<CgroupCreateResult, String> {
    let path = jailer_cgroup_path(&sandbox_id.to_string());
    let path = path.to_str().ok_or("VM cgroup path is not UTF-8")?;
    let result = create_cgroup_at(path, limits)?;
    if result.created {
        return Ok(result);
    }
    reapply_reused_vm_cgroup_limits_at(path, limits)?;
    Ok(result)
}

/// A prior interrupted preparation can leave an empty directory with only
/// some limits applied, including a previous VM's opt-in cpu.weight. Reapply
/// every limit before admitting a new process; an unset weight restores the
/// kernel default so a new VM never inherits the old one's share.
fn reapply_reused_vm_cgroup_limits_at(path: &str, limits: &CgroupLimits) -> Result<(), String> {
    write_cgroup_file(path, "cpu.max", &limits.cpu_max)?;
    write_cgroup_file(path, "memory.max", &limits.memory_max.to_string())?;
    write_cgroup_file(path, "memory.swap.max", "0")?;
    write_cgroup_file(path, "pids.max", &limits.pids_max.to_string())?;
    let weight = limits.cpu_weight.unwrap_or(KERNEL_DEFAULT_CPU_WEIGHT);
    write_cgroup_file(path, "cpu.weight", &weight.to_string())
}

const KERNEL_DEFAULT_CPU_WEIGHT: u32 = 100;

fn create_cgroup_at(
    cgroup_path: &str,
    limits: &CgroupLimits,
) -> Result<CgroupCreateResult, String> {
    let created = match fs::create_dir(cgroup_path) {
        Ok(()) => true,
        Err(error)
            if error.kind() == std::io::ErrorKind::AlreadyExists
                && Path::new(cgroup_path).is_dir() =>
        {
            false
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            fs::create_dir_all(cgroup_path)
                .map_err(|e| format!("failed to create cgroup {cgroup_path}: {e}"))?;
            true
        }
        Err(error) => return Err(format!("failed to create cgroup {cgroup_path}: {error}")),
    };

    if !created {
        return Ok(CgroupCreateResult { created });
    }

    // Set resource limits
    write_cgroup_file(cgroup_path, "cpu.max", &limits.cpu_max)?;
    write_cgroup_file(cgroup_path, "memory.max", &limits.memory_max.to_string())?;
    write_cgroup_file(cgroup_path, "memory.swap.max", "0")?; // Prevent swap data remanence
    write_cgroup_file(cgroup_path, "pids.max", &limits.pids_max.to_string())?;
    if let Some(weight) = limits.cpu_weight {
        write_cgroup_file(cgroup_path, "cpu.weight", &weight.to_string())?;
    }

    Ok(CgroupCreateResult { created })
}

/// Place the current process into a cgroup.
/// Must be called from the child process after fork, before exec.
pub fn join_cgroup(cgroup_path: &str) -> Result<(), String> {
    let procs_path = format!("{cgroup_path}/cgroup.procs");
    fs::write(&procs_path, "0").map_err(|e| format!("failed to write to {procs_path}: {e}"))
}

/// Validate the entire update before any file is written. Kernel I/O failures
/// can still leave a partial update across the individual cgroup files.
pub fn validate_cgroup_update(
    vcpu_count: Option<u32>,
    memory_mib: Option<u64>,
    pids_max: Option<u32>,
) -> Result<(), CgroupUpdateError> {
    if vcpu_count == Some(0) {
        return Err(CgroupUpdateError::Invalid(
            "vcpu_count must be greater than 0".into(),
        ));
    }
    if memory_mib.is_some_and(|value| value == 0 || value.checked_mul(MIB_BYTES).is_none()) {
        return Err(CgroupUpdateError::Invalid(
            "memory_mib must be nonzero and representable in bytes".into(),
        ));
    }
    if pids_max == Some(0) {
        return Err(CgroupUpdateError::Invalid(
            "pids_max must be greater than 0".into(),
        ));
    }
    Ok(())
}

/// Legacy executions have no allocation evidence. The caller must serialize
/// this read with the subsequent update and execution replacement. A reduction
/// does not establish a budget: after lowering, raising again stays forbidden.
pub fn cpu_quota_is_nonincreasing(
    sandbox_id: &str,
    vcpu_count: u32,
) -> Result<bool, CgroupUpdateError> {
    cpu_quota_is_nonincreasing_at(&jailer_cgroup_path(sandbox_id), vcpu_count)
}

fn cpu_quota_is_nonincreasing_at(
    cgroup_path: &Path,
    vcpu_count: u32,
) -> Result<bool, CgroupUpdateError> {
    let path = cgroup_path.join("cpu.max");
    let current =
        fs::read_to_string(&path).map_err(|source| CgroupUpdateError::Read { path, source })?;
    let invalid = || CgroupUpdateError::Invalid("invalid current CPU quota".into());
    let mut fields = current.split_whitespace();
    let quota = fields.next().ok_or_else(invalid)?;
    let period: u64 = fields
        .next()
        .ok_or_else(invalid)?
        .parse()
        .map_err(|_| invalid())?;
    if period == 0 || fields.next().is_some() {
        return Err(invalid());
    }
    if quota == "max" {
        return Ok(true);
    }
    let quota: u64 = quota.parse().map_err(|_| invalid())?;
    Ok(u128::from(vcpu_count) * u128::from(period) <= u128::from(quota))
}

/// Independent observations: an unreadable or unlimited controller tells us
/// nothing about the other controller. Never fall back to the launch budget.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AppliedResources {
    pub vcpu: Option<u32>,
    pub memory_mib: Option<u32>,
}

fn guest_mib(limit_mib: u64, scale: Option<u64>) -> Option<u32> {
    u32::try_from(sandbox_guest_memory_max_scaled_mib(
        limit_mib,
        DEFAULT_SANDBOX_MEMORY_HEADROOM_MIB,
        NonZeroU64::new(scale?),
    )?)
    .ok()
    .filter(|n| *n > 0)
}

pub fn applied_resources(path: &Path, recorded_guest_mib: Option<u64>) -> AppliedResources {
    let vcpu = fs::read_to_string(path.join("cpu.max"))
        .ok()
        .and_then(|v| parse_cpu_budget(v.trim()).ok())
        .map(|n| n.get().get());
    let memory_mib = fs::read_to_string(path.join("memory.max"))
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .filter(|bytes| bytes.is_multiple_of(MIB_BYTES))
        // A larger limit could be scaled overhead or a live resize. Without
        // the write-time policy we cannot distinguish them from memory.max.
        .and_then(|bytes| (bytes / MIB_BYTES).checked_sub(DEFAULT_SANDBOX_MEMORY_HEADROOM_MIB))
        .filter(|guest| Some(*guest) == recorded_guest_mib)
        .and_then(|guest| u32::try_from(guest).ok());
    AppliedResources { vcpu, memory_mib }
}

/// Deltas, not replacements: a later write can fail even if this one landed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AppliedLimit {
    Vcpu(u32),
    GuestMemoryMib(Option<u32>),
}

pub fn update_firecracker_cgroup(
    sandbox_id: &str,
    vcpu_count: Option<u32>,
    memory_mib: Option<u64>,
    pids_max: Option<u32>,
    headroom_scale: Option<u64>,
    record: impl FnMut(std::time::Instant, AppliedLimit),
) -> Result<(), CgroupUpdateError> {
    apply_limits(
        &jailer_cgroup_path(sandbox_id),
        vcpu_count,
        memory_mib,
        pids_max,
        headroom_scale,
        record,
    )
}

/// Write a live update's opt-in `cpu.weight` to a VM's cgroup. Called after
/// [`update_firecracker_cgroup`] accepted the update's limits.
pub fn update_firecracker_cgroup_cpu_weight(
    sandbox_id: &str,
    cpu_weight: Option<u32>,
) -> Result<(), CgroupUpdateError> {
    update_cgroup_cpu_weight_at(&jailer_cgroup_path(sandbox_id), cpu_weight)
}

fn update_cgroup_cpu_weight_at(
    cgroup_path: &Path,
    cpu_weight: Option<u32>,
) -> Result<(), CgroupUpdateError> {
    let Some(weight) = cpu_weight else {
        return Ok(());
    };
    if !CPU_WEIGHT_RANGE.contains(&weight) {
        return Err(CgroupUpdateError::Invalid(
            "cpu_weight must be between 1 and 10000".into(),
        ));
    }
    if !cgroup_path.exists() {
        return Err(CgroupUpdateError::NotFound(cgroup_path.to_owned()));
    }
    write_cgroup_file_typed(cgroup_path, "cpu.weight", &weight.to_string())
}

#[cfg(test)]
fn update_cgroup_at(
    cgroup_path: &Path,
    vcpu_count: Option<u32>,
    memory_mib: Option<u64>,
    pids_max: Option<u32>,
) -> Result<(), CgroupUpdateError> {
    apply_limits(
        cgroup_path,
        vcpu_count,
        memory_mib,
        pids_max,
        None,
        |_, _| {},
    )
}

fn apply_limits(
    cgroup_path: &Path,
    vcpu_count: Option<u32>,
    memory_mib: Option<u64>,
    pids_max: Option<u32>,
    headroom_scale: Option<u64>,
    mut record: impl FnMut(std::time::Instant, AppliedLimit),
) -> Result<(), CgroupUpdateError> {
    validate_cgroup_update(vcpu_count, memory_mib, pids_max)?;
    if !cgroup_path.exists() {
        return Err(CgroupUpdateError::NotFound(cgroup_path.to_owned()));
    }
    // Checked before any limit is written, so a refused update changes none.
    if let Some(memory_mib) = memory_mib {
        refuse_memory_below_current_limit(cgroup_path, memory_mib)?;
    }

    if let Some(vcpu_count) = vcpu_count {
        let cpu_max = format!("{} 100000", vcpu_count as u64 * 100_000);
        write_cgroup_file_typed(cgroup_path, "cpu.max", &cpu_max)?;
        record(std::time::Instant::now(), AppliedLimit::Vcpu(vcpu_count));
    }

    if let Some(memory_mib) = memory_mib {
        let memory_bytes = memory_mib * MIB_BYTES;
        write_cgroup_file_typed(cgroup_path, "memory.max", &memory_bytes.to_string())?;
        record(
            std::time::Instant::now(),
            AppliedLimit::GuestMemoryMib(guest_mib(memory_mib, headroom_scale)),
        );
    }

    if let Some(pids_max) = pids_max {
        write_cgroup_file_typed(cgroup_path, "pids.max", &pids_max.to_string())?;
    }

    Ok(())
}

/// Refuse a `memory.max` below the one the VM runs under. Launch sets it from
/// the guest's memory plus headroom, and a live update cannot shrink the
/// guest, so only a raise, or the same limit again, is safe.
fn refuse_memory_below_current_limit(
    cgroup_path: &Path,
    memory_mib: u64,
) -> Result<(), CgroupUpdateError> {
    let path = cgroup_path.join("memory.max");
    let current =
        fs::read_to_string(&path).map_err(|source| CgroupUpdateError::Read { path, source })?;
    // An unlimited VM ("max") has no safe lower limit.
    let current_bytes = match current.trim() {
        "max" => u64::MAX,
        value => value
            .parse()
            .map_err(|_| CgroupUpdateError::Invalid("invalid current memory.max".into()))?,
    };
    if memory_mib * MIB_BYTES < current_bytes {
        return Err(CgroupUpdateError::MemoryBelowCurrentLimit {
            requested_mib: memory_mib,
            current_mib: current_bytes / MIB_BYTES,
        });
    }
    Ok(())
}

pub fn sandbox_cgroup_processes(sandbox_id: &str) -> Vec<(PathBuf, u32)> {
    sandbox_cgroup_paths(sandbox_id)
        .into_iter()
        .flat_map(|path| {
            cgroup_process_ids(&path)
                .into_iter()
                .map(move |pid| (path.clone(), pid))
        })
        .collect()
}

pub fn sidecar_cgroup_process_ids(sandbox_id: &str) -> Result<Vec<u32>, std::io::Error> {
    cgroup_process_ids_result(&sidecar_cgroup_path_buf(sandbox_id))
}

/// PIDs in the sandbox's VM (jailer) cgroup, preserving the read error.
///
/// Cleanup liveness has to tell "this sandbox has no VM" apart
/// from "this could not be read", because only the first may authorize
/// stopping a runtime.
pub fn vm_cgroup_process_ids(sandbox_id: &str) -> Result<Vec<u32>, std::io::Error> {
    let procs_path = jailer_cgroup_path(sandbox_id).join("cgroup.procs");
    Ok(fs::read_to_string(procs_path)?
        .lines()
        .filter_map(|line| line.trim().parse::<u32>().ok())
        .collect())
}

/// Fallible occupancy evidence for reclamation, including non-leader threads
/// and descendants. Missing or malformed fields never mean an empty cgroup.
pub fn sandbox_cgroup_occupancy(sandbox_id: &str) -> [std::io::Result<bool>; 2] {
    sandbox_cgroup_paths(sandbox_id).map(|path| read_cgroup_populated(&path))
}

/// Absence is quiescent only when the directory itself is absent. A cgroup
/// with unreadable or missing occupancy evidence must not authorize mutation.
pub fn sandbox_is_quiescent(sandbox_id: &str) -> std::io::Result<bool> {
    for path in sandbox_cgroup_paths(sandbox_id) {
        if !cgroup_is_quiescent(&path)? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// VM-only occupancy check; sidecars can start concurrently with Firecracker.
pub fn firecracker_is_quiescent(sandbox_id: &str) -> std::io::Result<bool> {
    cgroup_is_quiescent(&jailer_cgroup_path(sandbox_id))
}

/// Returns the sandbox cgroup paths that still report `populated 1`.
///
/// Used by cleanup quiescence waits so they do not declare a sandbox drained
/// while a non-leader thread still occupies the cgroup (which would make the
/// subsequent `rmdir` fail with `EBUSY`).
pub fn sandbox_cgroups_populated(sandbox_id: &str) -> Vec<PathBuf> {
    sandbox_cgroup_paths(sandbox_id)
        .into_iter()
        .filter(|path| cgroup_populated(path))
        .collect()
}

/// Outcome of attempting to reclaim a single orphaned sandbox cgroup.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrphanReclaimOutcome {
    /// The cgroup was unpopulated and its directory tree was removed.
    Reclaimed,
    /// The cgroup still has live tasks; left untouched. A populated cgroup is
    /// either a racing create or a sandbox whose lease record was lost — it is
    /// handled by the per-sandbox cleanup path, never force-killed here.
    Populated,
    /// The cgroup directory was already gone.
    Absent,
}

/// Lists every per-sandbox cgroup directory under the base, as `(sandbox_id,
/// path)`. Handles both the sidecar (`sbx-<id>`) and jailer (`<id>`) naming;
/// non-sandbox entries (control files, the parent's own files) are ignored.
pub fn list_sandbox_cgroup_dirs() -> Vec<(String, PathBuf)> {
    list_sandbox_cgroup_dirs_in(Path::new(CGROUP_BASE))
}

fn list_sandbox_cgroup_dirs_in(base: &Path) -> Vec<(String, PathBuf)> {
    let mut dirs = Vec::new();
    let Ok(entries) = fs::read_dir(base) else {
        return dirs;
    };
    for entry in entries.flatten() {
        let Ok(file_type) = entry.file_type() else {
            continue;
        };
        if !file_type.is_dir() {
            continue;
        }
        let name = entry.file_name().to_string_lossy().into_owned();
        let id = name
            .strip_prefix("sbx-")
            .map(|rest| rest.to_string())
            .unwrap_or(name);
        // Only treat the directory as a sandbox cgroup if the (stripped) name
        // parses as a SandboxId, so the destructive reclaim sweep never matches
        // a non-sandbox cgroup under the SPACE parent (e.g. a future dashed
        // cgroup name) — keeping it within its safety contract.
        if id.parse::<SandboxId>().is_err() {
            continue;
        }
        dirs.push((id, entry.path()));
    }
    dirs
}

/// Reclaim an orphaned (untracked) sandbox cgroup directory, but only if it is
/// unpopulated.
///
/// This never sends a signal: an unpopulated cgroup has no live tasks, so even
/// if the orphan classification raced a live sandbox this cannot disturb it — a
/// populated cgroup is reported as [`OrphanReclaimOutcome::Populated`] and left
/// for the per-sandbox cleanup path. Child cgroups are removed bottom-up.
pub fn reclaim_unpopulated_cgroup(cgroup_path: &Path) -> Result<OrphanReclaimOutcome, String> {
    if !cgroup_path.exists() {
        return Ok(OrphanReclaimOutcome::Absent);
    }
    if cgroup_populated(cgroup_path) {
        return Ok(OrphanReclaimOutcome::Populated);
    }
    remove_cgroup_path(cgroup_path)
        .map(|_| OrphanReclaimOutcome::Reclaimed)
        .map_err(|error| error.to_string())
}

fn sandbox_cgroup_paths(sandbox_id: &str) -> [PathBuf; 2] {
    [
        sidecar_cgroup_path_buf(sandbox_id),
        jailer_cgroup_path(sandbox_id),
    ]
}

/// Return the cgroup path that must be serialized into a sidecar launch plan.
/// The typed sandbox ID keeps path components validated at this boundary.
pub fn sidecar_cgroup_path(sandbox_id: &SandboxId) -> String {
    format!("{CGROUP_BASE}/sbx-{sandbox_id}")
}

fn sidecar_cgroup_path_str(sandbox_id: &str) -> String {
    format!("{CGROUP_BASE}/sbx-{sandbox_id}")
}

fn sidecar_cgroup_path_buf(sandbox_id: &str) -> PathBuf {
    PathBuf::from(sidecar_cgroup_path_str(sandbox_id))
}

fn remove_cgroup_path(cgroup_path: &Path) -> Result<CgroupPathCleanupReport, CgroupRemovalError> {
    let fail = |source| CgroupRemovalError {
        path: cgroup_path.to_owned(),
        source,
    };
    match fs::symlink_metadata(cgroup_path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(CgroupPathCleanupReport::default());
        }
        Err(error) => return Err(fail(error)),
        Ok(_) => {}
    }
    // Killing tasks does not remove descendant cgroup directories.
    let child_cgroups_removed = remove_child_cgroups(cgroup_path);
    match fs::remove_dir(cgroup_path) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(fail(error)),
    }
    Ok(CgroupPathCleanupReport {
        present: true,
        removed: true,
        attempts: 1,
        child_cgroups_removed,
        ..Default::default()
    })
}

fn kill_cgroup_processes(cgroup_path: &Path) -> usize {
    let mut killed = 0;
    for pid in cgroup_process_ids(cgroup_path) {
        let Ok(raw_pid) = i32::try_from(pid) else {
            tracing::warn!(pid, "skipping cgroup process with pid outside i32 range");
            continue;
        };
        match crate::launch::signal_raw_process(raw_pid, libc::SIGKILL) {
            Ok(true) => killed += 1,
            Ok(false) => tracing::debug!(pid, "cgroup process was already gone before SIGKILL"),
            Err(error) => tracing::warn!(pid, %error, "failed to SIGKILL cgroup process"),
        }
    }
    killed
}

fn write_cgroup_file(cgroup_path: &str, file: &str, value: &str) -> Result<(), String> {
    let path = format!("{cgroup_path}/{file}");
    fs::write(&path, value).map_err(|e| format!("failed to write {path}: {e}"))
}

fn write_cgroup_file_typed(
    cgroup_path: &Path,
    file: &str,
    value: &str,
) -> Result<(), CgroupUpdateError> {
    let path = cgroup_path.join(file);
    fs::write(&path, value).map_err(|source| CgroupUpdateError::Write {
        path: path.display().to_string(),
        source,
    })
}

#[cfg(test)]
mod tests;
