use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::disk_admission::cache_handle::CacheDiskAdmissionHandle;
use pplx_space_node_disk_admission::{
    CacheDiskAdmissionConfig, CacheDiskAdmissionDecision, CacheDiskAdmissionReason,
    CacheDiskAdmissionState as CoreCacheDiskAdmissionState, CacheDiskAllocationClass,
    CacheDiskRefreshKind,
};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tonic::Status;

use crate::proto::{CacheDiskAdmissionState as ProtoCacheDiskAdmissionState, CacheDiskStatus};

pub mod cache_handle;
pub mod metrics;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DiskAllocationOperation {
    /// `PrepareSandbox` cloning a template rootfs: the sandbox has no disk on
    /// this node yet.
    PrepareSandbox,
    /// `PrepareSandbox` over a rootfs already on this node, such as a restore
    /// or restart of a sandbox that was suspended or stopped here.
    PrepareRetainedSandbox,
    PrepareExternalRootfs,
    BtrfsReceiveInstance,
}

impl DiskAllocationOperation {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::PrepareSandbox => "prepare_sandbox",
            Self::PrepareRetainedSandbox => "prepare_retained_sandbox",
            Self::PrepareExternalRootfs => "prepare_external_rootfs",
            Self::BtrfsReceiveInstance => "btrfs_receive_instance",
        }
    }

    /// Only a template clone is a new placement the `Warning` band refuses. A
    /// retained rootfs may be the sandbox's only copy; the other operations
    /// keep refusing only at the hard floor.
    pub fn allocation_class(self) -> CacheDiskAllocationClass {
        match self {
            Self::PrepareSandbox => CacheDiskAllocationClass::NewSandbox,
            Self::PrepareRetainedSandbox
            | Self::PrepareExternalRootfs
            | Self::BtrfsReceiveInstance => CacheDiskAllocationClass::Standard,
        }
    }
}

#[derive(Clone, Debug)]
pub struct DiskAdmission {
    handle: CacheDiskAdmissionHandle,
    pending_reservation_bytes: Arc<AtomicU64>,
    unknown_reservations: Arc<AtomicU64>,
}

impl DiskAdmission {
    pub async fn new(config: CacheDiskAdmissionConfig) -> Self {
        let (handle, initial_refresh) =
            CacheDiskAdmissionHandle::with_initial_refresh(config).await;
        let admission = Self {
            handle,
            pending_reservation_bytes: Arc::new(AtomicU64::new(0)),
            unknown_reservations: Arc::new(AtomicU64::new(0)),
        };
        if config.enabled {
            if let Err(error) = initial_refresh {
                tracing::warn!(%error, "initial disk admission refresh failed");
            }
            admission.emit_metrics();
        }
        admission
    }

    pub async fn from_env() -> Self {
        Self::new(CacheDiskAdmissionConfig::from_env()).await
    }

    pub fn config(&self) -> CacheDiskAdmissionConfig {
        self.handle.config()
    }

    pub fn pending_reservation_bytes(&self) -> u64 {
        self.pending_reservation_bytes.load(Ordering::Acquire)
    }

    pub fn cache_disk_status(&self) -> CacheDiskStatus {
        cache_disk_status_from_decision(&self.decision())
    }

    fn decision(&self) -> CacheDiskAdmissionDecision {
        // Observe the hold before sampling bytes: recovery publishes the known
        // charge before releasing its hold. The reverse order can miss both.
        let unknown = self.unknown_reservations.load(Ordering::Acquire);
        let mut decision = self.handle.evaluate(self.pending_reservation_bytes());
        if unknown != 0 {
            decision.state = CoreCacheDiskAdmissionState::Unavailable;
            decision.reason = CacheDiskAdmissionReason::DiskUnknownStale;
            decision.detail = format!(
                "{unknown} prepared rootfs recovery obligations have unknown disk reservations"
            );
        }
        decision
    }

    /// Free-space probes cannot reconstruct promises made to surviving writers.
    /// Keep admission closed until their markers are repaired or cleanup is confirmed.
    pub(crate) fn hold_unknown_reservation(&self) -> DiskAdmissionReservation {
        self.unknown_reservations.fetch_add(1, Ordering::AcqRel);
        DiskAdmissionReservation {
            counter: Arc::clone(&self.unknown_reservations),
            amount: 1,
            released: false,
        }
    }

    fn emit_metrics(&self) {
        let decision = self.decision();
        crate::disk_admission::cache_handle::emit_cache_disk_admission_metrics(&decision);
    }

    async fn refresh_once_result(&self) -> Result<(), String> {
        let result = crate::disk_admission::cache_handle::refresh_cache_disk_admission_once(
            &self.handle,
            CacheDiskRefreshKind::AfterAllocation,
        )
        .await;
        self.emit_metrics();
        result
    }

    pub fn start_refresh_loop(
        self: Arc<Self>,
        shutdown_token: CancellationToken,
        task_tracker: &TaskTracker,
    ) {
        if !self.config().enabled {
            return;
        }
        let handle = self.handle.clone();
        let admission = Arc::clone(&self);
        task_tracker.spawn(handle.start_refresh_loop(
            "space-node-manager",
            shutdown_token,
            move |_| admission.emit_metrics(),
        ));
    }

    fn try_add_pending_bytes(&self, bytes: u64) -> Result<u64, Status> {
        self.pending_reservation_bytes
            .try_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                current.checked_add(bytes)
            })
            .map(|previous| previous + bytes)
            .map_err(|_| {
                Status::resource_exhausted(
                    "node disk admission pending reservation counter overflow",
                )
            })
    }

    pub fn reserve(
        &self,
        operation: DiskAllocationOperation,
        requested_bytes: Option<u64>,
    ) -> Result<DiskAdmissionReservation, Status> {
        let reservation_bytes = self.reservation_bytes(requested_bytes);
        let pending_after = self.try_add_pending_bytes(reservation_bytes)?;
        let decision = self.decision();
        crate::disk_admission::cache_handle::emit_cache_disk_admission_metrics(&decision);

        if decision.admits(operation.allocation_class()) {
            tracing::debug!(
                operation_class = operation.as_str(),
                reservation_bytes,
                pending_after,
                reason = %decision.reason,
                "disk allocation admitted"
            );
            return Ok(DiskAdmissionReservation {
                counter: Arc::clone(&self.pending_reservation_bytes),
                amount: reservation_bytes,
                released: false,
            });
        }

        self.pending_reservation_bytes
            .fetch_sub(reservation_bytes, Ordering::AcqRel);
        tracing::warn!(
            operation_class = operation.as_str(),
            reservation_bytes,
            pending_after,
            reason = %decision.reason,
            detail = %decision.detail,
            "disk allocation rejected"
        );
        Err(Status::resource_exhausted(format!(
            "node disk admission rejected {}: {}",
            operation.as_str(),
            decision.reason
        )))
    }

    /// Increase an active reservation as streaming input grows beyond its
    /// initial estimate. Rolls back the increment and rejects with
    /// `ResourceExhausted` when the cache filesystem crosses its admission
    /// floor.
    pub fn grow_reservation(
        &self,
        reservation: &mut DiskAdmissionReservation,
        operation: DiskAllocationOperation,
        additional_bytes: u64,
    ) -> Result<(), Status> {
        if additional_bytes == 0 {
            return Ok(());
        }
        let next_reservation_amount = reservation
            .amount
            .checked_add(additional_bytes)
            .ok_or_else(|| Status::resource_exhausted("disk reservation amount overflow"))?;
        let pending_after = self.try_add_pending_bytes(additional_bytes)?;
        let decision = self.decision();
        crate::disk_admission::cache_handle::emit_cache_disk_admission_metrics(&decision);

        if decision.admits(operation.allocation_class()) {
            reservation.amount = next_reservation_amount;
            tracing::debug!(
                operation_class = operation.as_str(),
                additional_bytes,
                reservation_bytes = reservation.amount,
                pending_after,
                reason = %decision.reason,
                "disk allocation reservation expanded"
            );
            return Ok(());
        }

        self.pending_reservation_bytes
            .fetch_sub(additional_bytes, Ordering::AcqRel);
        tracing::warn!(
            operation_class = operation.as_str(),
            additional_bytes,
            reservation_bytes = reservation.amount,
            pending_after,
            reason = %decision.reason,
            detail = %decision.detail,
            "disk allocation expansion rejected"
        );
        Err(Status::resource_exhausted(format!(
            "node disk admission rejected {} growth: {}",
            operation.as_str(),
            decision.reason
        )))
    }

    /// Restores accounting for an allocation that was already in progress
    /// when node-manager restarted. It cannot be rejected after work began.
    pub fn restore_reservation(
        &self,
        operation: DiskAllocationOperation,
        requested_bytes: Option<u64>,
    ) -> DiskAdmissionReservation {
        let reservation_bytes = self.reservation_bytes(requested_bytes);
        let pending_after = self
            .pending_reservation_bytes
            .fetch_add(reservation_bytes, Ordering::AcqRel)
            .saturating_add(reservation_bytes);
        self.emit_metrics();
        tracing::info!(
            operation_class = operation.as_str(),
            reservation_bytes,
            pending_after,
            "restored disk allocation reservation"
        );
        DiskAdmissionReservation {
            counter: Arc::clone(&self.pending_reservation_bytes),
            amount: reservation_bytes,
            released: false,
        }
    }

    fn reservation_bytes(&self, requested_bytes: Option<u64>) -> u64 {
        let configured_bytes = self.config().allocation_reservation_bytes;
        requested_bytes
            .unwrap_or(configured_bytes)
            .max(configured_bytes)
    }

    pub async fn release_after_success(&self, reservation: DiskAdmissionReservation) {
        self.refresh_after_external_allocation().await;
        reservation.release();
    }

    pub async fn refresh_after_external_allocation(&self) {
        if let Err(error) = self.refresh_once_result().await {
            tracing::warn!(%error, "fresh disk measurement failed after external allocation");
        }
    }
}

fn cache_disk_status_from_decision(decision: &CacheDiskAdmissionDecision) -> CacheDiskStatus {
    let status = decision
        .measurement
        .as_ref()
        .map(|measurement| measurement.status);
    let btrfs = decision
        .measurement
        .as_ref()
        .and_then(|measurement| measurement.btrfs);
    CacheDiskStatus {
        statvfs_total_bytes: status.map_or(0, |status| status.total_bytes),
        statvfs_free_bytes: status.map_or(0, |status| status.free_bytes),
        statvfs_available_bytes: status.map_or(0, |status| status.available_bytes),
        statvfs_available_fraction: status.map_or(0.0, |status| status.available_fraction()),
        effective_statvfs_available_bytes: decision.effective_available_bytes,
        pending_reservation_bytes: decision.pending_reservation_bytes,
        admission_state: proto_cache_disk_admission_state(decision.state).into(),
        admission_reason: decision.reason.to_string(),
        admission_detail: decision.detail.clone(),
        btrfs_metadata_available_bytes: btrfs.map(|usage| usage.metadata_available_bytes()),
        btrfs_device_unallocated_bytes: btrfs.map(|usage| usage.device_unallocated_bytes),
    }
}

fn proto_cache_disk_admission_state(
    state: CoreCacheDiskAdmissionState,
) -> ProtoCacheDiskAdmissionState {
    match state {
        CoreCacheDiskAdmissionState::Ready => ProtoCacheDiskAdmissionState::Ready,
        CoreCacheDiskAdmissionState::Warning => ProtoCacheDiskAdmissionState::Warning,
        CoreCacheDiskAdmissionState::Full => ProtoCacheDiskAdmissionState::Full,
        CoreCacheDiskAdmissionState::Unavailable => ProtoCacheDiskAdmissionState::Unavailable,
    }
}

pub struct DiskAdmissionReservation {
    // Either reserved bytes or one unknown recovery obligation; both are owned
    // until successful completion/cleanup, independently of disk measurements.
    counter: Arc<AtomicU64>,
    amount: u64,
    released: bool,
}

impl DiskAdmissionReservation {
    pub fn release(mut self) {
        self.release_inner();
    }

    fn release_inner(&mut self) {
        if self.released {
            return;
        }
        self.counter.fetch_sub(self.amount, Ordering::AcqRel);
        self.released = true;
    }
}

impl Drop for DiskAdmissionReservation {
    fn drop(&mut self) {
        self.release_inner();
    }
}

#[cfg(test)]
mod tests;
