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
/// cgroup directory, with that directory's identity and when the reads
/// started and finished.
#[derive(Clone, Debug, Eq, PartialEq)]
struct VmCounters {
    /// Taken before the first read; growth between two samples of one cgroup
    /// runs from one start to the next.
    sampled_at: Instant,
    /// Taken after the last read, so every count was read by then.
    read_by: Instant,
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

    /// Every count of a cgroup created after `since`. Its counters started at
    /// zero no earlier than `since` and were all read by [`Self::read_by`],
    /// so the rate can only understate.
    fn growth_from_zero(&self, since: Instant) -> VmCgroupGrowth {
        VmCgroupGrowth {
            elapsed: self.read_by.saturating_duration_since(since),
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
    // Taken before any read through `dir`: those reads succeed only while
    // this cgroup exists, so a cgroup that later replaces it at the same path
    // is created after this instant.
    let sampled_at = Instant::now();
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
        sampled_at,
        read_by: Instant::now(),
        identity: (metadata.dev(), metadata.ino()),
        refault_file: usage.reclaim.workingset_refault_file,
        local_max_events: usage.local_max_events,
        io,
    };
    Some(VmSample { usage, counters })
}

/// The jailer cgroups listed in the parent directory at the start of a sweep,
/// by sandbox ID with their inode numbers.
#[derive(Clone, Debug, Eq, PartialEq)]
struct Listing {
    /// Taken before the directory was read, so a cgroup the listing lacks
    /// was created after this instant.
    at: Instant,
    cgroups: HashMap<SandboxId, u64>,
}

/// Lists the jailer cgroups under `parent`, or `None` when the directory or
/// one of its entries cannot be read, so absence from the listing is never
/// a guess. Entries that are not sandbox IDs, such as `sbx-<id>` sidecar
/// cgroups and the cgroup's control files, are skipped.
fn list_jailer_cgroups(parent: &Path) -> Option<Listing> {
    use std::os::unix::fs::DirEntryExt;
    let at = Instant::now();
    let mut cgroups = HashMap::new();
    for entry in std::fs::read_dir(parent).ok()? {
        let entry = entry.ok()?;
        let Some(sandbox_id) = entry
            .file_name()
            .to_str()
            .and_then(|name| name.parse::<SandboxId>().ok())
        else {
            continue;
        };
        cgroups.insert(sandbox_id, entry.ino());
    }
    Some(Listing { at, cgroups })
}

/// Keeps each VM's previous counters and returns the growth of the VMs
/// sampled in one sweep.
///
/// A rate needs a window that starts no later than the counters it divides, and
/// neither a sandbox's registration nor the previous sweep bounds when its
/// cgroup's counters started: cold start creates the jailer cgroup before it
/// registers the sandbox, and a survivor of a sandbox-manager restart carries
/// its lifetime counters. So a cgroup's first sample counts from zero only when
/// an earlier sweep's [`Listing`] lacked it or had another inode at its name,
/// since the latest such listing began; otherwise, including at the first
/// sweep, it is a baseline. This relies on a listing including every cgroup
/// that existed throughout it. Kernels whose kernfs `readdir` can skip an entry
/// when its predecessor is removed concurrently break that, and such a skipped
/// cgroup would count lifetime values from zero. A later sample of the same
/// cgroup grows from the previous one. A sample with a new cgroup identity
/// counts from zero since the previous sample, because the cgroup it replaced
/// still existed then ([`read_sample_from`]). Residency alone does not prove a
/// cgroup is new: teardown removes the jailer cgroup
/// (`try_terminate_sandbox_cgroups`, or orphan reclaim), but sandbox-manager
/// stops monitoring a sandbox independently and can re-arm it after a failed
/// teardown that left the old cgroup in place. So a departed sandbox's last
/// sample is kept until its cgroup directory is gone ([`Self::departed`],
/// [`Self::forget`]), and a returning sandbox with the same cgroup grows from
/// that sample.
#[derive(Default)]
struct GrowthTracker {
    vms: HashMap<SandboxId, VmCounters>,
    /// The previous sweep's listing; `None` before the first sweep or when
    /// that listing failed.
    listed: Option<Listing>,
    /// Listed cgroups not yet sampled whose creation a listing has bounded:
    /// the inode, and the start of the latest listing that lacked it. Kept
    /// across sweeps, so a cgroup first sampled a sweep or more after it was
    /// first listed still counts from zero.
    created_after: HashMap<SandboxId, (u64, Instant)>,
}

/// The instant after which the cgroup with `ino` at `sandbox_id` was created,
/// when `created_after` or the `previous` listing proves one.
fn creation_bound(
    created_after: &HashMap<SandboxId, (u64, Instant)>,
    previous: Option<&Listing>,
    sandbox_id: &SandboxId,
    ino: u64,
) -> Option<Instant> {
    match created_after.get(sandbox_id) {
        Some(&(bounded, since)) if bounded == ino => Some(since),
        _ => previous
            .filter(|listing| listing.cgroups.get(sandbox_id) != Some(&ino))
            .map(|listing| listing.at),
    }
}

impl GrowthTracker {
    /// Records one sweep, whose start listed `listing`, and returns each
    /// sampled VM's growth with its tags.
    fn record(
        &mut self,
        listing: Option<Listing>,
        sampled: Vec<(SandboxId, VmCounters, CgroupLimitBucket, AgeBucket)>,
    ) -> Vec<(VmCgroupGrowth, CgroupLimitBucket, AgeBucket)> {
        let previous = std::mem::replace(&mut self.listed, listing);
        let mut growth = Vec::new();
        for (sandbox_id, counters, limit, age) in sampled {
            let grew = match self.vms.get(&sandbox_id) {
                Some(previous) if previous.identity == counters.identity => {
                    Some(counters.growth_since(previous))
                }
                Some(previous) => Some(counters.growth_from_zero(previous.sampled_at)),
                None => creation_bound(
                    &self.created_after,
                    previous.as_ref(),
                    &sandbox_id,
                    counters.identity.1,
                )
                .map(|since| counters.growth_from_zero(since)),
            };
            self.vms.insert(sandbox_id, counters);
            growth.extend(grew.map(|grew| (grew, limit, age)));
        }
        // A failed listing proves nothing new and removes nothing: a kept
        // bound still applies only to a sample with the same inode.
        if let Some(current) = &self.listed {
            self.created_after = current
                .cgroups
                .iter()
                .filter(|(sandbox_id, _)| !self.vms.contains_key(sandbox_id))
                .filter_map(|(sandbox_id, &ino)| {
                    let since =
                        creation_bound(&self.created_after, previous.as_ref(), sandbox_id, ino)?;
                    Some((*sandbox_id, (ino, since)))
                })
                .collect();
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

/// Samples the resident VMs every [`SAMPLE_INTERVAL`].
pub(super) async fn run(
    sidecars: Arc<Mutex<HashMap<String, SidecarInfo>>>,
    reads: HostReads,
    shutdown: CancellationToken,
) {
    let parent = sandbox_cgroup_parent().await;
    sample(sidecars, reads, parent, shutdown, |max_events, growth| {
        if let Some(count) = max_events {
            cgroup_memory::vms_with_max_events(count);
        }
        for (growth, limit, age) in growth {
            cgroup_memory::emit_growth(growth, *limit, *age);
        }
    })
    .await;
}

/// The sampling loop of [`run`], reading jailer cgroups under `parent` and
/// passing each sweep's [`vms_with_max_events`] and growth to `observe`.
async fn sample(
    sidecars: Arc<Mutex<HashMap<String, SidecarInfo>>>,
    reads: HostReads,
    parent: Arc<Path>,
    shutdown: CancellationToken,
    mut observe: impl FnMut(Option<usize>, &[(VmCgroupGrowth, CgroupLimitBucket, AgeBucket)]),
) {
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
        // Listed before any sample of this sweep, so the next sweep knows which
        // cgroups were created since.
        let listing = {
            let parent = Arc::clone(&parent);
            let listing = reads.blocking(move || list_jailer_cgroups(&parent));
            tokio::select! {
                biased;
                _ = shutdown.cancelled() => return,
                listing = tokio::time::timeout(SWEEP_DEADLINE, listing) => {
                    listing.ok().flatten().flatten()
                }
            }
        };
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
        let listed_cgroups = listing.as_ref().map(|listing| listing.cgroups.len());
        let growth = tracker.record(listing, sampled);
        observe(
            vms_with_max_events(&resident, listed_cgroups, &growth),
            &growth,
        );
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
/// sample: 0 when no VM is resident and the sweep's listing found no jailer
/// cgroup ([`list_jailer_cgroups`]), and `None` when no VM had a comparable
/// local `max` count this sweep, so the count is unknown rather than 0. An
/// empty inventory alone is not 0: before startup recovery re-registers the VMs
/// that survived a restart, the inventory is empty while their cgroups are
/// listed.
fn vms_with_max_events(
    resident: &HashSet<SandboxId>,
    listed_cgroups: Option<usize>,
    growth: &[(VmCgroupGrowth, CgroupLimitBucket, AgeBucket)],
) -> Option<usize> {
    if resident.is_empty() {
        return (listed_cgroups == Some(0)).then_some(0);
    }
    let comparable: Vec<u64> = growth
        .iter()
        .filter_map(|(growth, ..)| growth.local_max_events)
        .collect();
    (!comparable.is_empty()).then(|| comparable.iter().filter(|&&events| events > 0).count())
}

#[cfg(test)]
mod tests;
