//! Periodic host memory observations of resident VM jailer cgroups.

use std::fs::File;
use std::os::fd::AsRawFd;
use std::os::unix::fs::MetadataExt;
use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};

use futures_util::{StreamExt, stream};
use jiff::Timestamp;
use pplx_space_cgroup_v2::io::{CgroupIoBytes, read_cgroup_io_bytes};
use pplx_space_cgroup_v2::memory::{CgroupMemoryUsage, read_cgroup_memory_usage};
use pplx_space_node_runtime_core::cgroup_paths::jailer_cgroup_path_in;
use pplx_space_sandbox_model::SandboxId;
use tokio::sync::Mutex;
use tokio::time::MissedTickBehavior;
use tokio_util::sync::CancellationToken;

use crate::metrics::sandbox::cgroup_memory::{self, AgeBucket, CgroupLimitBucket, VmCgroupGrowth};

use super::SidecarInfo;
use super::diagnostics::{HostReads, keyed_u64, read_small, sandbox_cgroup_parent};

const SAMPLE_INTERVAL: Duration = Duration::from_secs(30);
const SWEEP_DEADLINE: Duration = Duration::from_secs(5);
// Limit contention for the shared host-read pool.
const SAMPLE_CONCURRENCY: usize = 2;

/// One VM cgroup's cumulative counters, read through one open handle on the
/// cgroup directory, with that directory's identity and the time of the read.
#[derive(Clone, Debug, Eq, PartialEq)]
struct VmCounters {
    sampled_at: Instant,
    /// `(st_dev, st_ino)` of the cgroup directory. A cgroup recreated under
    /// the same sandbox ID has a new identity.
    identity: (u64, u64),
    refault_file: Option<u64>,
    local_max_events: Option<u64>,
    io: Option<CgroupIoBytes>,
}

impl VmCounters {
    /// Growth since `previous`, a sample of the same cgroup.
    fn growth_since(&self, previous: &Self) -> VmCgroupGrowth {
        let grew = |before: Option<u64>, after: Option<u64>| after?.checked_sub(before?);
        VmCgroupGrowth {
            elapsed: self
                .sampled_at
                .saturating_duration_since(previous.sampled_at),
            refault_file: grew(previous.refault_file, self.refault_file),
            local_max_events: grew(previous.local_max_events, self.local_max_events),
            io_read_bytes: match (&self.io, &previous.io) {
                (Some(io), Some(previous)) if reads_known(io) && reads_known(previous) => {
                    Some(io.growth_since(Some(previous)).read)
                }
                _ => None,
            },
        }
    }

    /// Every count of a cgroup created after `since`.
    fn growth_from_zero(&self, since: Instant) -> VmCgroupGrowth {
        VmCgroupGrowth {
            elapsed: self.sampled_at.saturating_duration_since(since),
            refault_file: self.refault_file,
            local_max_events: self.local_max_events,
            io_read_bytes: self
                .io
                .as_ref()
                .filter(|io| reads_known(io))
                .map(|io| io.growth_from_zero().read),
        }
    }
}

/// Whether `io` reports read bytes: it lists no device (nothing was read), or
/// some device line carries a parsable `rbytes`. Otherwise the read count is
/// unknown, not 0.
fn reads_known(io: &CgroupIoBytes) -> bool {
    io.devices.is_empty() || io.devices.iter().any(|device| device.read.is_some())
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct VmSample {
    usage: CgroupMemoryUsage,
    counters: VmCounters,
}

fn read_sample(cgroup: &Path) -> Option<VmSample> {
    read_sample_from(&File::open(cgroup).ok()?)
}

/// Reads every file through `dir`, an open handle on the jailer cgroup
/// directory, so the identity and the counters come from one cgroup
/// lifetime: once that cgroup is removed, lookups through the handle fail
/// with `NotFound` instead of reaching a cgroup recreated at the same path.
fn read_sample_from(dir: &File) -> Option<VmSample> {
    let metadata = dir.metadata().ok()?;
    if !metadata.is_dir() {
        return None;
    }
    let cgroup = PathBuf::from(format!("/proc/self/fd/{}", dir.as_raw_fd()));
    // A cgroup can retain charges after the VM exits. Don't sample it
    // unless the jailer cgroup still has a process.
    let events = read_small(&cgroup.join("cgroup.events")).ok()?;
    if keyed_u64(&events, "populated") != Some(1) {
        return None;
    }
    let usage = read_cgroup_memory_usage(&cgroup).ok()?;
    // `io.stat` exists only when the io controller is enabled for VM cgroups.
    let io = read_cgroup_io_bytes(&cgroup).ok();
    let counters = VmCounters {
        sampled_at: Instant::now(),
        identity: (metadata.dev(), metadata.ino()),
        refault_file: usage.reclaim.workingset_refault_file,
        local_max_events: usage.local_max_events,
        io,
    };
    Some(VmSample { usage, counters })
}

/// What the tracker knows about one sandbox's jailer cgroup before its next
/// sample.
#[derive(Clone, Debug, Eq, PartialEq)]
enum Baseline {
    /// The latest sample.
    Sampled(VmCounters),
    /// Resident but not yet sampled, and not resident at the sweep that
    /// started at this instant, so its cgroup was created after it.
    NewSince(Instant),
    /// Resident since the first sweep without being sampled: its cgroup may
    /// be of any age, so the first sample is a baseline.
    Unknown,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct Tracked {
    /// The start of the latest sweep at which the sandbox was resident.
    seen_at: Instant,
    baseline: Baseline,
}

/// Keeps each VM's previous counters and returns the growth of the VMs
/// sampled in one sweep.
///
/// Growth is counted from zero for a cgroup that is new since the previous
/// sweep: a sample whose cgroup identity differs from the previous sample's,
/// or of a sandbox the tracker has never seen or has forgotten. Only the
/// first sweep is a pure baseline; [`run`] takes it after startup recovery
/// has re-registered the VMs that survived a restart. Residency alone
/// does not prove a cgroup is new: teardown removes the jailer cgroup
/// (`try_terminate_sandbox_cgroups`, or orphan reclaim), but sandbox-manager
/// stops monitoring a sandbox independently and can re-arm it after a failed
/// teardown that left the old cgroup in place. So a departed sandbox's
/// identity is kept until its cgroup directory is gone ([`Self::departed`],
/// [`Self::forget`]), and a returning sandbox with the same cgroup grows from
/// its last sample.
#[derive(Default)]
struct GrowthTracker {
    /// The start of the previous sweep; `None` before the first.
    last_sweep: Option<Instant>,
    vms: HashMap<SandboxId, Tracked>,
}

impl GrowthTracker {
    /// Records one sweep that started at `sweep_at`, and returns each sampled
    /// VM's growth with its tags.
    fn record(
        &mut self,
        sweep_at: Instant,
        resident: &HashSet<SandboxId>,
        sampled: Vec<(SandboxId, VmCounters, CgroupLimitBucket, AgeBucket)>,
    ) -> Vec<(VmCgroupGrowth, CgroupLimitBucket, AgeBucket)> {
        let last = self.last_sweep.replace(sweep_at);
        let mut growth = Vec::new();
        for (sandbox_id, counters, limit, age) in sampled {
            let grew = last.and_then(|last| match self.vms.get(&sandbox_id) {
                None => Some(counters.growth_from_zero(last)),
                Some(Tracked {
                    baseline: Baseline::NewSince(since),
                    ..
                }) => Some(counters.growth_from_zero(*since)),
                Some(Tracked {
                    baseline: Baseline::Unknown,
                    ..
                }) => None,
                Some(Tracked {
                    seen_at,
                    baseline: Baseline::Sampled(previous),
                }) => Some(if previous.identity == counters.identity {
                    counters.growth_since(previous)
                } else if *seen_at == last {
                    // Recreated while resident, after the previous sample.
                    counters.growth_from_zero(previous.sampled_at)
                } else {
                    // Recreated while away, so after the previous sweep.
                    counters.growth_from_zero(last)
                }),
            });
            self.vms.insert(
                sandbox_id,
                Tracked {
                    seen_at: sweep_at,
                    baseline: Baseline::Sampled(counters),
                },
            );
            growth.extend(grew.map(|grew| (grew, limit, age)));
        }
        for sandbox_id in resident {
            let tracked = self.vms.entry(*sandbox_id).or_insert_with(|| Tracked {
                seen_at: sweep_at,
                baseline: last.map_or(Baseline::Unknown, Baseline::NewSince),
            });
            tracked.seen_at = sweep_at;
        }
        growth
    }

    /// Sandboxes the tracker remembers that are no longer resident.
    fn departed(&self, resident: &HashSet<SandboxId>) -> Vec<SandboxId> {
        self.vms
            .keys()
            .filter(|sandbox_id| !resident.contains(sandbox_id))
            .copied()
            .collect()
    }

    /// Forgets sandboxes whose jailer cgroup no longer exists, so any cgroup
    /// they return with is new.
    fn forget(&mut self, gone: &[SandboxId]) {
        for sandbox_id in gone {
            self.vms.remove(sandbox_id);
        }
    }
}

async fn sweep<T: Send, F: Future<Output = ()> + Send>(
    mut targets: Vec<T>,
    cursor: &mut usize,
    mut visit: impl FnMut(T) -> F + Send,
) -> bool {
    let len = targets.len();
    if len == 0 {
        return false;
    }
    let start = *cursor % len;
    targets.rotate_left(start);
    let mut completed = vec![false; len];
    stream::iter(targets.into_iter().enumerate())
        .map(|(index, target)| {
            let visit = visit(target);
            async move {
                visit.await;
                index
            }
        })
        .buffer_unordered(SAMPLE_CONCURRENCY)
        .take_until(tokio::time::sleep(SWEEP_DEADLINE))
        .for_each(|index| {
            if let Some(finished) = completed.get_mut(index) {
                *finished = true;
            }
            std::future::ready(())
        })
        .await;
    if let Some(first_incomplete) = completed.iter().position(|&finished| !finished) {
        // Resume at the first unfinished target, not a count of out-of-order
        // completions. If the first target stalled, let another go first.
        *cursor = (start + first_incomplete.max(1)) % len;
        return true;
    }
    false
}

/// Samples the resident VMs every [`SAMPLE_INTERVAL`], starting once
/// `recovered` is cancelled: before startup recovery re-registers the VMs that
/// survived a restart the inventory is empty, and a first sweep then would
/// baseline nothing and count each survivor's lifetime counters as one
/// interval's growth.
pub(super) async fn run(
    sidecars: Arc<Mutex<HashMap<String, SidecarInfo>>>,
    reads: HostReads,
    recovered: CancellationToken,
    shutdown: CancellationToken,
) {
    let parent = sandbox_cgroup_parent().await;
    sample(
        sidecars,
        reads,
        parent,
        recovered,
        shutdown,
        |max_events, growth| {
            if let Some(count) = max_events {
                cgroup_memory::vms_with_max_events(count);
            }
            for (growth, limit, age) in growth {
                cgroup_memory::emit_growth(growth, *limit, *age);
            }
        },
    )
    .await;
}

/// The sampling loop of [`run`], reading jailer cgroups under `parent` and
/// passing each sweep's [`vms_with_max_events`] and growth to `observe`.
async fn sample(
    sidecars: Arc<Mutex<HashMap<String, SidecarInfo>>>,
    reads: HostReads,
    parent: Arc<Path>,
    recovered: CancellationToken,
    shutdown: CancellationToken,
    mut observe: impl FnMut(Option<usize>, &[(VmCgroupGrowth, CgroupLimitBucket, AgeBucket)]),
) {
    tokio::select! {
        biased;
        _ = shutdown.cancelled() => return,
        _ = recovered.cancelled() => {}
    }
    let mut interval = tokio::time::interval(SAMPLE_INTERVAL);
    interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut cursor = 0;
    let mut tracker = GrowthTracker::default();
    loop {
        tokio::select! {
            biased;
            _ = shutdown.cancelled() => return,
            _ = interval.tick() => {}
        }
        let mut targets = {
            let sidecars = sidecars.lock().await;
            sidecars
                .values()
                .filter_map(|info| {
                    Some((info.sandbox_id.parse::<SandboxId>().ok()?, info.created_at))
                })
                .collect::<Vec<_>>()
        };
        targets.sort_unstable_by_key(|(sandbox_id, _)| *sandbox_id);
        let resident: HashSet<SandboxId> =
            targets.iter().map(|(sandbox_id, _)| *sandbox_id).collect();
        let now = Timestamp::now().as_second();
        let sweep_at = Instant::now();
        let sampled = std::sync::Mutex::new(Vec::new());
        let sweep = sweep(targets, &mut cursor, |(sandbox_id, created_at)| {
            let cgroup = jailer_cgroup_path_in(&parent, &sandbox_id.to_string());
            let reads = &reads;
            let sampled = &sampled;
            async move {
                if let Some(sample) = reads.blocking(move || read_sample(&cgroup)).await.flatten() {
                    let age = AgeBucket::from_age_secs(
                        created_at.and_then(|created_at| now.checked_sub(created_at.get())),
                    );
                    let limit = CgroupLimitBucket::from_memory_max(sample.usage.limit);
                    cgroup_memory::emit(
                        sample.usage.current_bytes,
                        sample.usage.anon_bytes,
                        limit,
                        age,
                    );
                    sampled
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .push((sandbox_id, sample.counters, limit, age));
                }
            }
        });
        tokio::select! {
            biased;
            _ = shutdown.cancelled() => return,
            truncated = sweep => {
                if truncated {
                    cgroup_memory::sweep_truncated();
                    tracing::warn!("VM cgroup memory sweep exceeded its deadline");
                }
            }
        }
        let sampled = sampled
            .into_inner()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let growth = tracker.record(sweep_at, &resident, sampled);
        observe(vms_with_max_events(&resident, &growth), &growth);
        let departed = tracker.departed(&resident);
        if !departed.is_empty() {
            let parent = Arc::clone(&parent);
            let gone = reads.blocking(move || {
                departed
                    .into_iter()
                    .filter(|sandbox_id| {
                        let cgroup = jailer_cgroup_path_in(&parent, &sandbox_id.to_string());
                        std::fs::symlink_metadata(cgroup)
                            .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound)
                    })
                    .collect::<Vec<_>>()
            });
            // A stalled read pool delays forgetting, never the next sweep.
            let gone = tokio::select! {
                biased;
                _ = shutdown.cancelled() => return,
                gone = tokio::time::timeout(SWEEP_DEADLINE, gone) => gone.ok().flatten(),
            };
            tracker.forget(&gone.unwrap_or_default());
        }
    }
}

/// How many sampled VMs reached their own `memory.max` since their previous
/// sample: 0 when no VM is resident, and `None` when no VM had a comparable
/// local `max` count this sweep, so the count is unknown rather than 0.
fn vms_with_max_events(
    resident: &HashSet<SandboxId>,
    growth: &[(VmCgroupGrowth, CgroupLimitBucket, AgeBucket)],
) -> Option<usize> {
    if resident.is_empty() {
        return Some(0);
    }
    let comparable: Vec<u64> = growth
        .iter()
        .filter_map(|(growth, ..)| growth.local_max_events)
        .collect();
    (!comparable.is_empty()).then(|| comparable.iter().filter(|&&events| events > 0).count())
}

#[cfg(test)]
mod tests;
