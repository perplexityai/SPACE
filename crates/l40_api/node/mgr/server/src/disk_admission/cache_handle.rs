//! The cache disk's admission state, refreshed on a timer, and its metrics.

use std::any::Any;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use pplx_space_node_disk_admission::{
    CacheDiskAdmissionConfig, CacheDiskAdmissionDecision, CacheDiskAdmissionMonitor,
    CacheDiskAdmissionReason, CacheDiskAdmissionState, CacheDiskRefreshKind, VolumeEntry,
};
use tokio_util::sync::CancellationToken;

pub const CACHE_DISK_ADMISSION_REFRESH_INTERVAL: Duration = Duration::from_secs(10);
/// How long startup waits for the first listing of the volume files before it
/// serves with the volumes unknown.
const FIRST_VOLUME_LISTING_WAIT: Duration = Duration::from_secs(2);

#[derive(Clone, Debug)]
pub struct CacheDiskAdmissionHandle {
    config: CacheDiskAdmissionConfig,
    monitor: Arc<CacheDiskAdmissionMonitor>,
    /// Room held for volumes that no listing has counted yet.
    held: HeldVolumes,
    /// Numbers holds and listings in the order they are asked for.
    sequence: Arc<AtomicU64>,
    /// A test's measurement and volume byte count, used instead of the disk's.
    #[cfg(test)]
    pub(super) scripted: Option<(pplx_space_node_disk_admission::CacheDiskMeasurement, u64)>,
    /// The blocking job receives from this ahead of a listing, so a test can
    /// stall it.
    #[cfg(test)]
    pub(super) before_listing: Option<Arc<Mutex<std::sync::mpsc::Receiver<()>>>>,
    /// The free space a test gives the listing jobs to publish.
    #[cfg(test)]
    pub(super) listing_probe: Option<pplx_space_node_disk_admission::CacheDiskMeasurement>,
    /// Counts the jobs that look at the disk.
    #[cfg(test)]
    pub(super) looks: Arc<std::sync::atomic::AtomicUsize>,
    /// A timer's look receives from this ahead of the probe, so a test can
    /// stall it.
    #[cfg(test)]
    pub(super) before_look: Option<Arc<Mutex<std::sync::mpsc::Receiver<()>>>>,
    /// A test's start limit, used instead of [`FIRST_VOLUME_LISTING_WAIT`].
    #[cfg(test)]
    pub(super) first_listing_wait: Option<Duration>,
}

type HeldVolumes = Arc<Mutex<Vec<(u64, VolumeEntry, Box<dyn Any + Send>)>>>;

impl CacheDiskAdmissionHandle {
    pub(super) fn counts_layered_volumes(&self) -> bool {
        self.monitor.counts_layered_volumes()
    }

    pub(super) fn counts_volumes(&self) -> bool {
        self.monitor.counts_volumes()
    }

    fn new(config: CacheDiskAdmissionConfig, volume_devices: bool) -> Self {
        Self {
            config,
            monitor: Arc::new(
                CacheDiskAdmissionMonitor::new(PathBuf::from(
                    pplx_space_host_layout::paths::VOLUME_FILE_DIR,
                ))
                .with_volumes(volume_devices),
            ),
            held: HeldVolumes::default(),
            sequence: Arc::default(),
            #[cfg(test)]
            scripted: None,
            #[cfg(test)]
            before_listing: None,
            #[cfg(test)]
            listing_probe: None,
            #[cfg(test)]
            looks: Arc::default(),
            #[cfg(test)]
            before_look: None,
            #[cfg(test)]
            first_listing_wait: None,
        }
    }

    #[cfg(test)]
    pub(super) fn new_for_test(config: CacheDiskAdmissionConfig) -> Self {
        Self::new(config, true)
    }

    #[cfg(test)]
    pub(super) fn set_monitor(&mut self, monitor: CacheDiskAdmissionMonitor) {
        self.monitor = Arc::new(monitor);
        self.scripted = None;
    }

    pub async fn with_initial_refresh(
        config: CacheDiskAdmissionConfig,
        volume_devices: bool,
    ) -> (Self, Result<(), String>) {
        let handle = Self::new(config, volume_devices);
        let refresh_result = if config.enabled {
            handle.first_refresh().await
        } else {
            Ok(())
        };
        (handle, refresh_result)
    }

    pub fn config(&self) -> CacheDiskAdmissionConfig {
        self.config
    }

    /// Lists the volume files on a blocking thread and drops the room held for
    /// each volume that the listing counted. `hold` joins the rest before the
    /// task starts, so it stays held until a listing asked for after it counts
    /// its volume, also when this task fails or the caller stops waiting.
    /// Answers whether nothing is still held for it.
    pub(super) fn list_volume_files_then_release(
        &self,
        hold: Option<(VolumeEntry, Box<dyn Any + Send>)>,
    ) -> tokio::task::JoinHandle<bool> {
        let monitor = Arc::clone(&self.monitor);
        let held = Arc::clone(&self.held);
        let holding = hold.map(|(volume, hold)| {
            let since = self.sequence.fetch_add(1, Ordering::SeqCst);
            let mut held = held.lock().unwrap_or_else(|e| e.into_inner());
            held.push((since, volume, hold));
            since
        });
        // A listing asked for before a hold may have missed part of its volume.
        let listing = self.sequence.fetch_add(1, Ordering::SeqCst);
        #[cfg(test)]
        let before_listing = self.before_listing.clone();
        #[cfg(test)]
        let listing_probe = self.listing_probe;
        #[cfg(test)]
        self.looks.fetch_add(1, Ordering::SeqCst);
        tokio::task::spawn_blocking(move || {
            #[cfg(test)]
            if let Some(stall) = before_listing {
                let _ = stall.lock().unwrap_or_else(|e| e.into_inner()).recv();
            }
            let probe = pplx_space_node_disk_admission::read_cache_disk_measurement;
            #[cfg(test)]
            let probe = move || listing_probe.map_or_else(probe, Ok);
            let mut done = true;
            monitor.refresh_volume_files_then(probe, |counted| {
                let mut held = held.lock().unwrap_or_else(|e| e.into_inner());
                held.retain(|(since, volume, _)| *since > listing || !counted.contains(volume));
                done = !held.iter().any(|(since, ..)| Some(*since) == holding);
            });
            done
        })
    }

    async fn first_refresh(&self) -> Result<(), String> {
        let first_listing_wait = FIRST_VOLUME_LISTING_WAIT;
        #[cfg(test)]
        let first_listing_wait = self.first_listing_wait.unwrap_or(first_listing_wait);
        // With volumes off the start takes one look and waits for it, however
        // long it takes.
        if !self.counts_volumes() {
            return refresh_cache_disk_admission_once(self, CacheDiskRefreshKind::Periodic).await;
        }
        let monitor = Arc::clone(&self.monitor);
        let probe = pplx_space_node_disk_admission::read_cache_disk_measurement;
        #[cfg(test)]
        let listing_probe = self.listing_probe;
        #[cfg(test)]
        let probe = move || listing_probe.map_or_else(probe, Ok);
        tokio::task::spawn_blocking(move || monitor.refresh_first(first_listing_wait, probe))
            .await
            .map_err(|error| format!("disk admission refresh task failed: {error}"))?
            .map(|_| ())
            .map_err(|error| error.to_string())
    }

    async fn list_volume_files(&self) {
        if let Err(error) = self.list_volume_files_then_release(None).await {
            tracing::warn!(%error, "volume file listing task failed");
        }
    }

    pub fn evaluate(&self, pending_reservation_bytes: u64) -> CacheDiskAdmissionDecision {
        #[cfg(test)]
        if let Some((measurement, volume_unwritten_bytes)) = self.scripted {
            let mut decision = pplx_space_node_disk_admission::evaluate_cache_disk_measurement(
                self.config,
                measurement,
                pending_reservation_bytes,
            );
            decision.volume_unwritten_bytes = volume_unwritten_bytes;
            return decision;
        }
        self.monitor
            .evaluate_cached(self.config, pending_reservation_bytes)
    }

    pub fn start_refresh_loop<F>(
        &self,
        name: &'static str,
        shutdown_token: CancellationToken,
        on_refresh: F,
    ) -> tokio::task::JoinHandle<()>
    where
        F: Fn(&CacheDiskAdmissionHandle) + Send + Sync + 'static,
    {
        tokio::spawn(run_cache_disk_admission_refresh_loop(
            name,
            self.clone(),
            shutdown_token,
            on_refresh,
        ))
    }
}

pub async fn start_cache_disk_admission_refresh_loop<F>(
    name: &'static str,
    config: CacheDiskAdmissionConfig,
    shutdown_token: CancellationToken,
    on_refresh: F,
) -> (CacheDiskAdmissionHandle, tokio::task::JoinHandle<()>)
where
    F: Fn(&CacheDiskAdmissionHandle) + Send + Sync + 'static,
{
    let (handle, initial_refresh) =
        CacheDiskAdmissionHandle::with_initial_refresh(config, super::volume_devices_on()).await;
    if !config.enabled {
        return (handle, tokio::spawn(async {}));
    }
    if let Err(error) = initial_refresh {
        tracing::warn!(%error, "initial cache disk admission refresh failed");
    }
    on_refresh(&handle);
    let refresh_task = handle.start_refresh_loop(name, shutdown_token, on_refresh);
    (handle, refresh_task)
}

pub async fn refresh_cache_disk_admission_once(
    handle: &CacheDiskAdmissionHandle,
    kind: CacheDiskRefreshKind,
) -> Result<(), String> {
    #[cfg(test)]
    handle.looks.fetch_add(1, Ordering::SeqCst);
    tokio::task::spawn_blocking({
        let monitor = Arc::clone(&handle.monitor);
        #[cfg(test)]
        let before_look = handle.before_look.clone();
        move || {
            #[cfg(test)]
            if let Some(stall) = before_look {
                let _ = stall.lock().unwrap_or_else(|e| e.into_inner()).recv();
            }
            monitor.refresh(kind)
        }
    })
    .await
    .map_err(|error| format!("disk admission refresh task failed: {error}"))?
    .map(|_| ())
    .map_err(|error| error.to_string())
}

async fn run_cache_disk_admission_refresh_loop<F>(
    name: &'static str,
    handle: CacheDiskAdmissionHandle,
    shutdown_token: CancellationToken,
    on_refresh: F,
) where
    F: Fn(&CacheDiskAdmissionHandle) + Send + Sync + 'static,
{
    let probes = async {
        loop {
            if let Err(error) =
                refresh_cache_disk_admission_once(&handle, CacheDiskRefreshKind::Periodic).await
            {
                tracing::warn!(%error, "cache disk admission refresh failed");
            }
            on_refresh(&handle);

            tokio::select! {
                () = shutdown_token.cancelled() => break,
                () = tokio::time::sleep(CACHE_DISK_ADMISSION_REFRESH_INTERVAL) => {}
            }
        }
    };
    // Its own loop: a slow listing must not hold up the disk probe.
    let listings = async {
        loop {
            tokio::select! {
                () = shutdown_token.cancelled() => break,
                () = handle.list_volume_files() => {}
            }
            tokio::select! {
                () = shutdown_token.cancelled() => break,
                () = tokio::time::sleep(CACHE_DISK_ADMISSION_REFRESH_INTERVAL) => {}
            }
        }
    };
    // With volumes off there is nothing to list, and the probe is the only look.
    if handle.counts_volumes() {
        tokio::join!(probes, listings);
    } else {
        probes.await;
    }
    tracing::debug!(name, "cache disk admission refresh loop stopped");
}

pub fn emit_cache_disk_admission_metrics(decision: &CacheDiskAdmissionDecision) {
    // The state shown is the one the node publishes.
    let decision = &decision.clone().published();
    if let Some(measurement) = decision.measurement {
        crate::disk_admission::metrics::sandbox_admission_available_fraction(
            measurement.status.available_fraction(),
        );
        crate::disk_admission::metrics::sandbox_admission_available_bytes(
            measurement.status.available_bytes,
        );
        crate::disk_admission::metrics::sandbox_admission_volume_unwritten_bytes(
            decision.volume_unwritten_bytes,
        );
        crate::disk_admission::metrics::sandbox_admission_volume_unreadable_entries(
            decision.unreadable_volume_entries,
        );
        let metadata_pressure = matches!(
            decision.reason,
            CacheDiskAdmissionReason::BtrfsAllocationPressure
        );
        crate::disk_admission::metrics::sandbox_admission_btrfs_allocation_pressure(
            "metadata_growth",
            metadata_pressure,
        );
    }
    crate::disk_admission::metrics::sandbox_admission_effective_available_bytes(
        decision.effective_available_bytes,
    );
    crate::disk_admission::metrics::sandbox_admission_pending_reservation_bytes(
        decision.pending_reservation_bytes,
    );
    if matches!(
        decision.state,
        CacheDiskAdmissionState::Warning | CacheDiskAdmissionState::Full
    ) {
        tracing::warn!(
            state = ?decision.state,
            reason = %decision.reason,
            effective_available_bytes = decision.effective_available_bytes,
            pending_reservation_bytes = decision.pending_reservation_bytes,
            volume_unwritten_bytes = decision.volume_unwritten_bytes,
            hard_floor_bytes = decision.hard_floor_bytes,
            "node disk admission threshold crossed"
        );
    }
}

#[cfg(test)]
mod tests;
