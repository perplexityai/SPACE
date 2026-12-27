//! Node-local `/space/cache` allocation admission.

use std::path::{Path, PathBuf};
use std::sync::mpsc::RecvTimeoutError;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use pplx_space_btrfs::{BtrfsError, FilesystemUsage, read_filesystem_usage};
use pplx_space_host_linux::disk::{DiskStatus, statvfs_status};

mod volumes;

use volumes::VolumeFiles;
pub use volumes::{VolumeEntry, layered_volume_bound};

const GIB: u64 = 1024 * 1024 * 1024;

pub const DEFAULT_MIN_AVAILABLE_FRACTION: f64 = 0.05;
pub const DEFAULT_WARNING_AVAILABLE_FRACTION: f64 = 0.10;
pub const DEFAULT_MIN_AVAILABLE_BYTES: u64 = 50 * GIB;
pub const DEFAULT_ALLOCATION_RESERVATION_BYTES: u64 = 8 * GIB;
pub const DEFAULT_BTRFS_METADATA_MIN_AVAILABLE_BYTES: u64 = 512 * 1024 * 1024;
pub const DEFAULT_BTRFS_UNALLOCATED_MIN_BYTES: u64 = GIB;
pub const DEFAULT_MEASUREMENT_TTL: Duration = Duration::from_secs(30);

const ENV_MIN_AVAILABLE_BYTES: &str = "SPACE_NODE_DISK_ADMISSION_MIN_AVAILABLE_BYTES";
const TEST_HOOK_ALLOCATION_RESERVATION_BYTES: &str =
    "SPACE_NODE_DISK_ADMISSION_ALLOCATION_RESERVATION_BYTES";

#[derive(Clone, Copy, Debug)]
pub struct CacheDiskAdmissionConfig {
    pub enabled: bool,
    pub min_available_fraction: f64,
    pub warning_available_fraction: f64,
    pub min_available_bytes: u64,
    pub allocation_reservation_bytes: u64,
}

impl Default for CacheDiskAdmissionConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            min_available_fraction: DEFAULT_MIN_AVAILABLE_FRACTION,
            warning_available_fraction: DEFAULT_WARNING_AVAILABLE_FRACTION,
            min_available_bytes: DEFAULT_MIN_AVAILABLE_BYTES,
            allocation_reservation_bytes: DEFAULT_ALLOCATION_RESERVATION_BYTES,
        }
    }
}

impl CacheDiskAdmissionConfig {
    /// Fraction thresholds, the enabled switch and the per-allocation
    /// reservation are fixed; only the byte floor is tunable from the
    /// environment (the reservation has a test hook for small kind caches).
    pub fn from_env() -> Self {
        let default = Self::default();
        Self {
            min_available_bytes: env_u64(ENV_MIN_AVAILABLE_BYTES, default.min_available_bytes),
            // Kind and tests shrink the reservation to fit a small cache
            // filesystem; release binaries never read it.
            allocation_reservation_bytes: pplx_space_test_hooks::test_hook_var(
                TEST_HOOK_ALLOCATION_RESERVATION_BYTES,
            )
            .and_then(|value| value.trim().parse::<u64>().ok())
            .unwrap_or(default.allocation_reservation_bytes),
            ..default
        }
    }

    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "fraction is normalized into 0..=1 before conversion"
    )]
    pub fn fraction_floor_bytes(self, total_bytes: u64) -> u64 {
        (total_bytes as f64 * self.min_available_fraction.clamp(0.0, 1.0)).ceil() as u64
    }

    pub fn hard_floor_bytes(self, total_bytes: u64) -> u64 {
        self.fraction_floor_bytes(total_bytes)
            .max(self.min_available_bytes)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CacheDiskMeasurement {
    pub status: DiskStatus,
    pub btrfs: Option<FilesystemUsage>,
}

/// The room a node has left once its volumes have written all they may, less
/// `save_reserve_bytes`, kept back for saving them. Only a volume attach keeps
/// that back: a new sandbox, the node's state and what it publishes pass 0.
/// Every check of room beside volumes is this sum held against one line of a
/// decision: `hard_floor_bytes` for a new sandbox, `offer_line_bytes` for a new
/// volume and for what the node publishes.
#[must_use]
pub fn room_beside_volumes(
    available_bytes: u64,
    unwritten_volume_bytes: u64,
    save_reserve_bytes: u64,
) -> u64 {
    available_bytes
        .saturating_sub(unwritten_volume_bytes)
        .saturating_sub(save_reserve_bytes)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CacheDiskAdmissionState {
    Ready,
    Warning,
    Full,
    Unavailable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CacheDiskSchedulingEffect {
    Open,
    WarnOnly,
    Full,
    Unavailable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CacheDiskAdmissionReason {
    Disabled,
    Open,
    WarningAvailable,
    DiskUnknownStale,
    DiskAvailableBelowThreshold,
    BtrfsAllocationPressure,
    /// What the volumes may still write leaves too little for a new sandbox.
    DiskCommittedToVolumes,
}

impl CacheDiskAdmissionReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Disabled => "disk_admission_disabled",
            Self::Open => "disk_open",
            Self::WarningAvailable => "disk_available_warning",
            Self::DiskUnknownStale => "disk_unknown_stale",
            Self::DiskAvailableBelowThreshold => "disk_available_below_threshold",
            Self::BtrfsAllocationPressure => "btrfs_allocation_pressure",
            Self::DiskCommittedToVolumes => "disk_committed_to_volumes",
        }
    }
}

impl std::fmt::Display for CacheDiskAdmissionReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Debug)]
pub struct CacheDiskAdmissionDecision {
    pub state: CacheDiskAdmissionState,
    pub reason: CacheDiskAdmissionReason,
    pub detail: String,
    pub measurement: Option<CacheDiskMeasurement>,
    pub effective_available_bytes: u64,
    pub pending_reservation_bytes: u64,
    /// What the volumes on the node may still write. Only a new sandbox
    /// and a volume attach are judged with it taken off; state, reason and
    /// `effective_available_bytes` are those of real free space.
    pub volume_unwritten_bytes: u64,
    /// The part of `volume_unwritten_bytes` counted for entries that cannot
    /// be read. Only a volume attach is judged with it.
    pub unreadable_volume_bytes: u64,
    /// The listing holds entries that cannot be read and no volume that can,
    /// so `listed_available_bytes` does not bind a new sandbox.
    pub unreadable_volumes_only: bool,
    /// Volume entries counted at the largest amount because they cannot be
    /// read, and at least one while the volumes are unknown.
    pub unreadable_volume_entries: u64,
    /// No listing of the volumes that is recent and complete: the sum above is
    /// the last known one. A volume attach is refused; a new sandbox is not
    /// refused for this.
    pub volumes_unknown: bool,
    /// Free space read right after the listing that the sum comes from. A later
    /// reading can only make the volume check stricter. `None` when the listing
    /// holds no volume.
    pub listed_available_bytes: Option<u64>,
    pub hard_floor_bytes: u64,
    /// The floor plus the room between the warning and the minimum
    /// fractions. A volume attach leaves this much, and a node whose volume
    /// promises leave less is no longer offered to new sandboxes.
    pub offer_line_bytes: u64,
    pub stale_measurement: bool,
}

/// What an allocation does to the node, which decides whether the `Warning`
/// band still admits it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CacheDiskAllocationClass {
    /// Clones a fresh rootfs for a sandbox that has no disk on this node: a
    /// new placement. Refused from `Warning` on. Node-ctl already marks a
    /// `Warning` node placement-blocked, so this only bites while that label
    /// lags or on a path that does not consult it, and refusing it keeps a
    /// filling node from accepting work that could have run anywhere.
    NewSandbox,
    /// Every other allocation, refused only at `Full` or `Unavailable`. This
    /// includes preparing a sandbox whose rootfs is already on this node:
    /// that restore or restart may have no other copy, so refusing it in
    /// `Warning` would strand the sandbox rather than move it.
    Standard,
    /// A volume that gets a file on this node: admitted as [`Self::Standard`]
    /// is, and only if the volume files leave room above the floor.
    VolumeAttach,
}

impl CacheDiskAdmissionDecision {
    /// Whether this decision admits an allocation of `class`.
    pub fn admits(&self, class: CacheDiskAllocationClass) -> bool {
        let effect = self.scheduling_effect();
        let real_space_admits = matches!(
            effect,
            CacheDiskSchedulingEffect::Open | CacheDiskSchedulingEffect::WarnOnly
        );
        match class {
            CacheDiskAllocationClass::NewSandbox => {
                effect == CacheDiskSchedulingEffect::Open
                    && self.fits_beside_readable_volumes(self.hard_floor_bytes)
            }
            CacheDiskAllocationClass::Standard => real_space_admits,
            CacheDiskAllocationClass::VolumeAttach => {
                // The offer line, not the floor: an attach must not take the
                // room that absorbs writes until the node stops being offered.
                real_space_admits
                    && !self.volumes_unknown
                    && self.fits_beside(
                        self.volume_unwritten_bytes,
                        self.listed_available_bytes,
                        self.offer_line_bytes,
                    )
            }
        }
    }

    /// What volumes that can be read may still write. One that cannot be read
    /// must not close a node to new sandboxes.
    fn readable_unwritten_bytes(&self) -> u64 {
        self.volume_unwritten_bytes
            .saturating_sub(self.unreadable_volume_bytes)
    }

    /// Whether `line` still holds once the readable volumes are fully written.
    fn fits_beside_readable_volumes(&self, line: u64) -> bool {
        self.fits_beside(
            self.readable_unwritten_bytes(),
            self.listed_available_bytes
                .filter(|_| !self.unreadable_volumes_only),
            line,
        )
    }

    /// This decision as told to whoever chooses a node. Volume promises turn
    /// an open node into a warning one before [`Self::admits`] refuses a new
    /// sandbox, so that none is sent here to be refused. With no promise it
    /// is this decision unchanged.
    #[must_use]
    pub fn published(mut self) -> Self {
        let closes = !self.fits_beside_readable_volumes(self.hard_floor_bytes)
            || (self.readable_unwritten_bytes() > 0
                && !self.fits_beside_readable_volumes(self.offer_line_bytes));
        if self.state == CacheDiskAdmissionState::Ready && closes {
            self.state = CacheDiskAdmissionState::Warning;
            self.reason = CacheDiskAdmissionReason::DiskCommittedToVolumes;
            self.detail = format!(
                "volumes may still write {} bytes, which leaves a new sandbox less than {} bytes",
                self.readable_unwritten_bytes(),
                self.offer_line_bytes
            );
        }
        self
    }

    fn fits_beside(
        &self,
        unwritten_bytes: u64,
        listed_available_bytes: Option<u64>,
        line: u64,
    ) -> bool {
        let at_listing = listed_available_bytes.map_or(u64::MAX, |available| {
            available.saturating_sub(self.pending_reservation_bytes)
        });
        // Nothing is kept back for saves yet.
        let available = self.effective_available_bytes.min(at_listing);
        room_beside_volumes(available, unwritten_bytes, 0) >= line
    }

    /// [`Self::admits`] for a [`CacheDiskAllocationClass::Standard`] allocation.
    pub fn allows_new_allocation(&self) -> bool {
        self.admits(CacheDiskAllocationClass::Standard)
    }

    pub fn scheduling_effect(&self) -> CacheDiskSchedulingEffect {
        match self.state {
            CacheDiskAdmissionState::Ready => CacheDiskSchedulingEffect::Open,
            CacheDiskAdmissionState::Warning => CacheDiskSchedulingEffect::WarnOnly,
            CacheDiskAdmissionState::Full => CacheDiskSchedulingEffect::Full,
            CacheDiskAdmissionState::Unavailable => CacheDiskSchedulingEffect::Unavailable,
        }
    }
}

#[derive(Clone, Debug, thiserror::Error)]
pub enum CacheDiskProbeError {
    #[error("statvfs /space/cache failed")]
    Statvfs,
    /// statvfs succeeded; `status` is that fresh reading.
    #[error("btrfs filesystem usage /space/cache failed: {detail}")]
    Btrfs { status: DiskStatus, detail: String },
    /// The start stopped waiting for the probe, which carries on by itself.
    #[error("the disk measurement of /space/cache did not finish in time")]
    TimedOut,
}

/// Why a refresh ran, which decides what a failed probe does to the cached
/// measurement.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CacheDiskRefreshKind {
    /// A scheduled refresh. A failure keeps the last measurement, or, when
    /// only the btrfs probe failed, publishes the fresh statvfs reading with
    /// the last btrfs usage and its timestamp. [`DEFAULT_MEASUREMENT_TTL`]
    /// bounds how long admission trusts either, so only a run of consecutive
    /// failures closes admission.
    Periodic,
    /// A refresh after an allocation consumed space. A failure never keeps
    /// statvfs free space measured before that allocation, because the caller
    /// is about to release the reservation that covered it.
    AfterAllocation,
}

#[derive(Clone, Copy, Debug)]
struct CachedMeasurement {
    measured_at: Instant,
    measurement: CacheDiskMeasurement,
}

/// A listing of the volumes with the free space read right after it. A sum is
/// only ever compared with free space this old or newer, never older: a volume
/// written between the two is then counted twice rather than not at all.
#[derive(Clone, Copy, Debug)]
struct ListedVolumes {
    /// When the listing began.
    listed_at: Instant,
    available_bytes: u64,
    unwritten_bytes: u64,
    unreadable_bytes: u64,
    unreadable_entries: u64,
    unlisted: bool,
    /// Also true with nothing left to write.
    holds_volume: bool,
    /// As `holds_volume`, for volumes that can be read.
    holds_readable_volume: bool,
}

/// Lists a root again, from what it last held, and keeps the answer.
fn relist(
    held: &Mutex<VolumeFiles>,
    list: impl FnOnce(&VolumeFiles) -> VolumeFiles,
) -> VolumeFiles {
    let previous = held.lock().unwrap_or_else(|e| e.into_inner()).clone();
    let listed = list(&previous);
    *held.lock().unwrap_or_else(|e| e.into_inner()) = listed.clone();
    listed
}

/// The volumes one listing read, once it was published with its free space.
#[derive(Debug, Default)]
pub struct CountedVolumes {
    plain: std::collections::BTreeSet<std::ffi::OsString>,
    layered: std::collections::BTreeSet<std::ffi::OsString>,
}

impl CountedVolumes {
    pub fn contains(&self, volume: &VolumeEntry) -> bool {
        match volume {
            VolumeEntry::Plain(name) => self.plain.contains(name),
            VolumeEntry::Layered(name) => self.layered.contains(name),
        }
    }
}

#[derive(Debug)]
pub struct CacheDiskAdmissionMonitor {
    last_good: Mutex<Option<CachedMeasurement>>,
    refresh_lock: Mutex<()>,
    volumes: Mutex<VolumeFiles>,
    /// Orders listings. Separate from `refresh_lock`: a slow listing must not
    /// delay or age the disk measurement.
    listing_lock: Mutex<()>,
    /// `None` while volumes are off: no folder is looked at.
    volume_root: Option<PathBuf>,
    /// `None` until the caller names it: no layered volume is counted.
    layered_volume_root: Option<PathBuf>,
    layered_volumes: Mutex<VolumeFiles>,
    /// What decisions use. `None` until a listing and its free space are in.
    listed: Mutex<Option<ListedVolumes>>,
}

impl CacheDiskAdmissionMonitor {
    /// Counts the plain volume files under `volume_root`, the folder they are
    /// made in.
    pub fn new(volume_root: PathBuf) -> Self {
        Self {
            last_good: Mutex::default(),
            refresh_lock: Mutex::default(),
            volumes: Mutex::new(VolumeFiles::unknown()),
            listing_lock: Mutex::default(),
            volume_root: Some(volume_root),
            layered_volume_root: None,
            layered_volumes: Mutex::default(),
            listed: Mutex::default(),
        }
    }

    /// With `on` false no volume folder is looked at and no decision holds
    /// room for a volume: only what is written counts, as free space.
    #[must_use]
    pub fn with_volumes(mut self, on: bool) -> Self {
        if !on {
            self.volume_root = None;
        }
        self
    }

    pub fn counts_volumes(&self) -> bool {
        self.volume_root.is_some()
    }

    /// Also counts the layered volumes under `root`, one directory each. It
    /// must be the root their records are written under.
    #[must_use]
    pub fn with_layered_volume_root(mut self, root: PathBuf) -> Self {
        self.layered_volume_root = Some(root);
        self.layered_volumes = Mutex::new(VolumeFiles::unknown());
        self
    }

    /// Whether layered volumes are counted, so that room can be held for one.
    pub fn counts_layered_volumes(&self) -> bool {
        self.counts_volumes() && self.layered_volume_root.is_some()
    }

    pub fn evaluate_cached(
        &self,
        config: CacheDiskAdmissionConfig,
        pending_reservation_bytes: u64,
    ) -> CacheDiskAdmissionDecision {
        self.evaluate_cached_at(Instant::now(), config, pending_reservation_bytes)
    }

    fn evaluate_cached_at(
        &self,
        now: Instant,
        config: CacheDiskAdmissionConfig,
        pending_reservation_bytes: u64,
    ) -> CacheDiskAdmissionDecision {
        if !config.enabled {
            return disabled_decision(pending_reservation_bytes);
        }

        let Some(cached) = self.cached_measurement() else {
            return unavailable_decision(
                config,
                pending_reservation_bytes,
                "no cached disk measurement available".to_string(),
            );
        };

        if now.saturating_duration_since(cached.measured_at) > DEFAULT_MEASUREMENT_TTL {
            return unavailable_decision(
                config,
                pending_reservation_bytes,
                "cached disk measurement is stale".to_string(),
            );
        }

        let mut decision =
            evaluate_cache_disk_measurement(config, cached.measurement, pending_reservation_bytes);
        if !self.counts_volumes() {
            return decision;
        }
        let listed = *self.listed.lock().unwrap_or_else(|e| e.into_inner());
        decision.volumes_unknown = listed.is_none_or(|listed| {
            listed.unlisted
                || now.saturating_duration_since(listed.listed_at) > DEFAULT_MEASUREMENT_TTL
        });
        if let Some(listed) = listed {
            decision.volume_unwritten_bytes = listed.unwritten_bytes;
            decision.unreadable_volume_bytes = listed.unreadable_bytes;
            decision.unreadable_volumes_only = listed.holds_volume && !listed.holds_readable_volume;
            decision.unreadable_volume_entries = listed.unreadable_entries;
            decision.listed_available_bytes = listed.holds_volume.then_some(listed.available_bytes);
        }
        if decision.volumes_unknown {
            decision.unreadable_volume_entries = decision.unreadable_volume_entries.max(1);
        }
        decision
    }

    /// The first refresh after start. The volume files are listed ahead of the
    /// probe, so a node with none is judged on real space from its first answer.
    /// A listing still running after `wait` carries on by itself, and the
    /// volumes are unknown until it ends. The disk is then probed with `wait`
    /// as its limit, so that a probe that hangs cannot hold up the start.
    /// When the listing ends in time, the probe that follows it has a further
    /// `wait` of its own, so this blocks for up to twice `wait`.
    pub fn refresh_first(
        self: &Arc<Self>,
        wait: Duration,
        probe: impl Fn() -> Result<CacheDiskMeasurement, CacheDiskProbeError> + Clone + Send + 'static,
    ) -> Result<CacheDiskMeasurement, CacheDiskProbeError> {
        self.refresh_first_with(wait, volumes::list_volume_files, probe)
    }

    fn refresh_first_with(
        self: &Arc<Self>,
        wait: Duration,
        list: impl FnOnce(&Path, &VolumeFiles) -> VolumeFiles + Send + 'static,
        probe: impl Fn() -> Result<CacheDiskMeasurement, CacheDiskProbeError> + Clone + Send + 'static,
    ) -> Result<CacheDiskMeasurement, CacheDiskProbeError> {
        let (listed, has_listed) = std::sync::mpsc::channel();
        let (published, has_published) = std::sync::mpsc::channel();
        let monitor = Arc::clone(self);
        let after_listing = probe.clone();
        std::thread::spawn(move || {
            let mut looked = None;
            monitor.refresh_volume_files_with(
                list,
                || {
                    // Nobody is left to tell when the listing outlasted the wait.
                    let _ = listed.send(());
                    let result = after_listing();
                    looked = Some(result.clone());
                    result
                },
                |_| {},
            );
            let _ = published.send(looked);
        });
        // A listing that ended in time is followed by the one look a start
        // takes anyway.
        if has_listed.recv_timeout(wait).is_ok() {
            match has_published.recv_timeout(wait) {
                Ok(Some(result)) => return result,
                // The look hangs. A second one would only wait behind it.
                Err(RecvTimeoutError::Timeout) => return Err(CacheDiskProbeError::TimedOut),
                Ok(None) | Err(RecvTimeoutError::Disconnected) => {}
            }
        }
        let (looked, has_looked) = std::sync::mpsc::channel();
        let monitor = Arc::clone(self);
        std::thread::spawn(move || {
            let result = monitor.refresh_with(CacheDiskRefreshKind::Periodic, Instant::now, probe);
            let _ = looked.send(result);
        });
        has_looked
            .recv_timeout(wait)
            .unwrap_or(Err(CacheDiskProbeError::TimedOut))
    }

    /// Lists the volumes again, reads free space and publishes the two
    /// together. Blocks for as long as the file system takes; a listing holds
    /// nothing the disk probe or a decision needs meanwhile.
    pub fn refresh_volume_files(&self) {
        self.refresh_volume_files_then(read_cache_disk_measurement, |_| {});
    }

    /// [`Self::refresh_volume_files`] with the probe to use. `published` gets
    /// what was counted, nothing if no free space could be read, before any
    /// later listing can begin.
    pub fn refresh_volume_files_then(
        &self,
        probe: impl FnOnce() -> Result<CacheDiskMeasurement, CacheDiskProbeError>,
        published: impl FnOnce(&CountedVolumes),
    ) {
        self.refresh_volume_files_with(volumes::list_volume_files, probe, published);
    }

    fn refresh_volume_files_with(
        &self,
        list: impl FnOnce(&Path, &VolumeFiles) -> VolumeFiles,
        probe: impl FnOnce() -> Result<CacheDiskMeasurement, CacheDiskProbeError>,
        published: impl FnOnce(&CountedVolumes),
    ) {
        let _listing = self.listing_lock.lock().unwrap_or_else(|e| e.into_inner());
        let listed_at = Instant::now();
        let plain = self
            .volume_root
            .as_ref()
            .map_or_else(VolumeFiles::default, |root| {
                relist(&self.volumes, |previous| list(root, previous))
            });
        let layered = self
            .layered_volume_root
            .as_ref()
            .filter(|_| self.counts_volumes())
            .map_or_else(VolumeFiles::default, |root| {
                relist(&self.layered_volumes, |previous| {
                    volumes::list_layered_volumes(root, previous)
                })
            });
        let available_bytes =
            match self.refresh_with(CacheDiskRefreshKind::Periodic, Instant::now, probe) {
                Ok(measurement) => Some(measurement.status.available_bytes),
                Err(CacheDiskProbeError::Btrfs { status, .. }) => Some(status.available_bytes),
                Err(CacheDiskProbeError::Statvfs | CacheDiskProbeError::TimedOut) => None,
            };
        let unlisted = plain.unlisted || layered.unlisted;
        let mut current = self.listed.lock().unwrap_or_else(|e| e.into_inner());
        let mut counted = CountedVolumes::default();
        if let Some(available_bytes) = available_bytes {
            // A listing cut short names no volume, so it keeps what was known.
            let holds_volume = plain.unwritten_bytes > 0
                || layered.unwritten_bytes > 0
                || !plain.counted.is_empty()
                || !layered.counted.is_empty()
                || plain.saw_volume
                || layered.saw_volume
                || (unlisted && current.is_some_and(|current| current.holds_volume));
            let holds_readable_volume = [&plain, &layered]
                .iter()
                .any(|files| files.saw_volume || files.unwritten_bytes > files.unreadable_bytes)
                || (unlisted && current.is_some_and(|current| current.holds_readable_volume));
            *current = Some(ListedVolumes {
                listed_at,
                available_bytes,
                unwritten_bytes: plain
                    .unwritten_bytes
                    .saturating_add(layered.unwritten_bytes),
                unreadable_bytes: plain
                    .unreadable_bytes
                    .saturating_add(layered.unreadable_bytes),
                unreadable_entries: plain
                    .unreadable_entries
                    .saturating_add(layered.unreadable_entries),
                unlisted,
                holds_volume,
                holds_readable_volume,
            });
            counted.plain = plain.counted;
            counted.layered = layered.counted;
        } else if unlisted && let Some(current) = current.as_mut() {
            // With no free space to pair it with, only the stricter part holds.
            current.unlisted = true;
        }
        drop(current);
        published(&counted);
    }

    pub fn refresh(
        &self,
        kind: CacheDiskRefreshKind,
    ) -> Result<CacheDiskMeasurement, CacheDiskProbeError> {
        self.refresh_with(kind, Instant::now, read_cache_disk_measurement)
    }

    fn refresh_with(
        &self,
        kind: CacheDiskRefreshKind,
        now: impl FnOnce() -> Instant,
        probe: impl FnOnce() -> Result<CacheDiskMeasurement, CacheDiskProbeError>,
    ) -> Result<CacheDiskMeasurement, CacheDiskProbeError> {
        // The blocking job owns this lock, including when its async waiter is
        // cancelled. Never publish an older probe after releasing a reservation
        // against a newer observation, or make a slow observation look fresh.
        let _refresh = self.refresh_lock.lock().unwrap_or_else(|e| e.into_inner());
        let measured_at = now();
        let result = probe();
        let mut last_good = self.last_good.lock().unwrap_or_else(|e| e.into_inner());
        *last_good = match &result {
            Ok(measurement) => Some(CachedMeasurement {
                measured_at,
                measurement: *measurement,
            }),
            Err(error) => retained_after_failed_refresh(*last_good, kind, error),
        };
        result
    }

    fn cached_measurement(&self) -> Option<CachedMeasurement> {
        let last_good = self
            .last_good
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *last_good
    }
}

/// The measurement to keep after a failed probe; `None` closes admission.
fn retained_after_failed_refresh(
    previous: Option<CachedMeasurement>,
    kind: CacheDiskRefreshKind,
    error: &CacheDiskProbeError,
) -> Option<CachedMeasurement> {
    let previous_btrfs = previous.and_then(|cached| {
        let btrfs = cached.measurement.btrfs?;
        Some((cached.measured_at, btrfs))
    });
    if let (CacheDiskProbeError::Btrfs { status, .. }, Some((measured_at, btrfs))) =
        (error, previous_btrfs)
    {
        // The fresh statvfs reading already reflects any finished allocation,
        // so it is safe to publish even after one. The btrfs usage beside it
        // may be up to the TTL old and may predate allocations that finished
        // since; keeping its timestamp stops the merge from extending that.
        return Some(CachedMeasurement {
            measured_at,
            measurement: CacheDiskMeasurement {
                status: *status,
                btrfs: Some(btrfs),
            },
        });
    }
    match kind {
        CacheDiskRefreshKind::Periodic => previous,
        CacheDiskRefreshKind::AfterAllocation => None,
    }
}

pub fn read_cache_disk_measurement() -> Result<CacheDiskMeasurement, CacheDiskProbeError> {
    let status = read_cache_disk_status().ok_or(CacheDiskProbeError::Statvfs)?;
    let path = Path::new(pplx_space_host_layout::paths::SPACE_CACHE_DIR);
    let btrfs = match read_filesystem_usage(path) {
        Ok(usage) => Some(usage),
        Err(error) if is_non_btrfs_usage_error(&error) => None,
        Err(error) => {
            return Err(CacheDiskProbeError::Btrfs {
                status,
                detail: error.to_string(),
            });
        }
    };
    Ok(CacheDiskMeasurement { status, btrfs })
}

fn is_non_btrfs_usage_error(error: &BtrfsError) -> bool {
    match error {
        BtrfsError::SpawnBtrfs(error) if error.kind() == std::io::ErrorKind::NotFound => true,
        BtrfsError::CliFailed { stderr, .. } => {
            let stderr = stderr.to_ascii_lowercase();
            stderr.contains("not a btrfs") || stderr.contains("not btrfs")
        }
        _ => false,
    }
}

pub fn evaluate_cache_disk_measurement(
    config: CacheDiskAdmissionConfig,
    measurement: CacheDiskMeasurement,
    pending_reservation_bytes: u64,
) -> CacheDiskAdmissionDecision {
    if !config.enabled {
        return disabled_decision(pending_reservation_bytes);
    }

    let hard_floor_bytes = if measurement.btrfs.is_some() {
        config.hard_floor_bytes(measurement.status.total_bytes)
    } else {
        config.fraction_floor_bytes(measurement.status.total_bytes)
    };
    let total_bytes = measurement.status.total_bytes;
    let offer_line_bytes = hard_floor_bytes.saturating_add(
        CacheDiskAdmissionConfig {
            min_available_fraction: config.warning_available_fraction,
            ..config
        }
        .fraction_floor_bytes(total_bytes)
        .saturating_sub(config.fraction_floor_bytes(total_bytes)),
    );
    let effective_available_bytes = measurement
        .status
        .available_bytes
        .saturating_sub(pending_reservation_bytes);

    if btrfs_allocation_pressure(measurement, hard_floor_bytes) {
        return CacheDiskAdmissionDecision {
            state: CacheDiskAdmissionState::Full,
            reason: CacheDiskAdmissionReason::BtrfsAllocationPressure,
            detail: "btrfs metadata is low and cannot safely grow from unallocated space"
                .to_string(),
            measurement: Some(measurement),
            effective_available_bytes,
            pending_reservation_bytes,
            volume_unwritten_bytes: 0,
            unreadable_volume_bytes: 0,
            unreadable_volumes_only: false,
            unreadable_volume_entries: 0,
            volumes_unknown: false,
            listed_available_bytes: None,
            hard_floor_bytes,
            offer_line_bytes,
            stale_measurement: false,
        };
    }

    if effective_available_bytes < hard_floor_bytes {
        return CacheDiskAdmissionDecision {
            state: CacheDiskAdmissionState::Full,
            reason: CacheDiskAdmissionReason::DiskAvailableBelowThreshold,
            detail: format!(
                "effective available bytes {effective_available_bytes} below floor {hard_floor_bytes}"
            ),
            measurement: Some(measurement),
            effective_available_bytes,
            pending_reservation_bytes,
            volume_unwritten_bytes: 0,
            unreadable_volume_bytes: 0,
            unreadable_volumes_only: false,
            unreadable_volume_entries: 0,
            volumes_unknown: false,
            listed_available_bytes: None,
            hard_floor_bytes,
            offer_line_bytes,
            stale_measurement: false,
        };
    }

    if measurement.status.available_fraction() < config.warning_available_fraction {
        return CacheDiskAdmissionDecision {
            state: CacheDiskAdmissionState::Warning,
            reason: CacheDiskAdmissionReason::WarningAvailable,
            detail: "disk available fraction below warning threshold".to_string(),
            measurement: Some(measurement),
            effective_available_bytes,
            pending_reservation_bytes,
            volume_unwritten_bytes: 0,
            unreadable_volume_bytes: 0,
            unreadable_volumes_only: false,
            unreadable_volume_entries: 0,
            volumes_unknown: false,
            listed_available_bytes: None,
            hard_floor_bytes,
            offer_line_bytes,
            stale_measurement: false,
        };
    }

    CacheDiskAdmissionDecision {
        state: CacheDiskAdmissionState::Ready,
        reason: CacheDiskAdmissionReason::Open,
        detail: "disk admission open".to_string(),
        measurement: Some(measurement),
        effective_available_bytes,
        pending_reservation_bytes,
        volume_unwritten_bytes: 0,
        unreadable_volume_bytes: 0,
        unreadable_volumes_only: false,
        unreadable_volume_entries: 0,
        volumes_unknown: false,
        listed_available_bytes: None,
        hard_floor_bytes,
        offer_line_bytes,
        stale_measurement: false,
    }
}

fn btrfs_allocation_pressure(measurement: CacheDiskMeasurement, hard_floor_bytes: u64) -> bool {
    let Some(btrfs) = measurement.btrfs else {
        return false;
    };
    let metadata_low = btrfs.metadata_total_bytes > 0
        && btrfs.metadata_available_bytes() < DEFAULT_BTRFS_METADATA_MIN_AVAILABLE_BYTES;
    let cannot_grow_metadata =
        btrfs.device_unallocated_bytes < DEFAULT_BTRFS_UNALLOCATED_MIN_BYTES.min(hard_floor_bytes);
    metadata_low && cannot_grow_metadata
}

fn disabled_decision(pending_reservation_bytes: u64) -> CacheDiskAdmissionDecision {
    CacheDiskAdmissionDecision {
        state: CacheDiskAdmissionState::Ready,
        reason: CacheDiskAdmissionReason::Disabled,
        detail: "disk admission disabled".to_string(),
        measurement: None,
        effective_available_bytes: u64::MAX,
        pending_reservation_bytes,
        volume_unwritten_bytes: 0,
        unreadable_volume_bytes: 0,
        unreadable_volumes_only: false,
        unreadable_volume_entries: 0,
        volumes_unknown: false,
        listed_available_bytes: None,
        hard_floor_bytes: 0,
        offer_line_bytes: 0,
        stale_measurement: false,
    }
}

fn unavailable_decision(
    config: CacheDiskAdmissionConfig,
    pending_reservation_bytes: u64,
    detail: String,
) -> CacheDiskAdmissionDecision {
    CacheDiskAdmissionDecision {
        state: CacheDiskAdmissionState::Unavailable,
        reason: CacheDiskAdmissionReason::DiskUnknownStale,
        detail,
        measurement: None,
        effective_available_bytes: 0,
        pending_reservation_bytes,
        volume_unwritten_bytes: 0,
        unreadable_volume_bytes: 0,
        unreadable_volumes_only: false,
        unreadable_volume_entries: 0,
        volumes_unknown: false,
        listed_available_bytes: None,
        hard_floor_bytes: config.min_available_bytes,
        offer_line_bytes: 0,
        stale_measurement: true,
    }
}

#[cfg(unix)]
fn read_cache_disk_status() -> Option<DiskStatus> {
    statvfs_status(pplx_space_host_layout::paths::SPACE_CACHE_DIR)
}

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.trim().parse::<u64>().ok())
        .unwrap_or(default)
}

#[cfg(test)]
mod tests;
