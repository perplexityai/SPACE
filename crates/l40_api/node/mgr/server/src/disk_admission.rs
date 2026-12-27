use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::disk_admission::cache_handle::CacheDiskAdmissionHandle;
use pplx_space_node_disk_admission::{
    CacheDiskAdmissionConfig, CacheDiskAdmissionDecision, CacheDiskAdmissionReason,
    CacheDiskAdmissionState as CoreCacheDiskAdmissionState, CacheDiskAllocationClass,
    CacheDiskRefreshKind, VolumeEntry, layered_volume_bound,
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
    /// A volume that gets a file on this node, at its full size.
    VolumeAttach,
}

impl DiskAllocationOperation {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::PrepareSandbox => "prepare_sandbox",
            Self::PrepareRetainedSandbox => "prepare_retained_sandbox",
            Self::PrepareExternalRootfs => "prepare_external_rootfs",
            Self::BtrfsReceiveInstance => "btrfs_receive_instance",
            Self::VolumeAttach => "attach_volume",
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
            Self::VolumeAttach => CacheDiskAllocationClass::VolumeAttach,
        }
    }
}

/// What became of the room held for a new volume.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VolumeRelease {
    /// A listing has read the volume, so nothing is held for it any more.
    Done,
    /// No listing has read the volume yet. The room stays held until one does.
    NotCounted,
}

/// Whether volumes are on in this program. It does not start with a wrong value
/// of the setting. One that is read all the same counts as on: it must not read
/// as "no volumes here".
pub(crate) fn volume_devices_on() -> bool {
    pplx_space_env_vars::volume_devices_from_env().unwrap_or(true)
}

#[derive(Clone, Debug)]
pub struct DiskAdmission {
    handle: CacheDiskAdmissionHandle,
    pending_reservation_bytes: Arc<AtomicU64>,
    /// Volumes being made. Apart from the pending bytes, which every operation
    /// is judged against: a volume not yet written takes no space from a
    /// sandbox that already lives here.
    pending_volume_bytes: Arc<AtomicU64>,
    unknown_reservations: Arc<AtomicU64>,
}

impl DiskAdmission {
    /// `volume_devices` is the node's volume setting: off, no volume folder is
    /// looked at and no volume is attached.
    pub async fn new(config: CacheDiskAdmissionConfig, volume_devices: bool) -> Self {
        let (handle, initial_refresh) =
            CacheDiskAdmissionHandle::with_initial_refresh(config, volume_devices).await;
        let admission = Self {
            handle,
            pending_reservation_bytes: Arc::new(AtomicU64::new(0)),
            pending_volume_bytes: Arc::new(AtomicU64::new(0)),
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
        Self::new(CacheDiskAdmissionConfig::from_env(), volume_devices_on()).await
    }

    pub fn config(&self) -> CacheDiskAdmissionConfig {
        self.handle.config()
    }

    pub fn pending_reservation_bytes(&self) -> u64 {
        self.pending_reservation_bytes.load(Ordering::Acquire)
    }

    pub fn cache_disk_status(&self) -> CacheDiskStatus {
        cache_disk_status_from_decision(&self.decision().published())
    }

    fn decision(&self) -> CacheDiskAdmissionDecision {
        // Observe the hold before sampling bytes: recovery publishes the known
        // charge before releasing its hold. The reverse order can miss both.
        let unknown = self.unknown_reservations.load(Ordering::Acquire);
        // Read first, because a volume's room is released only after a listing
        // counts it: read after the evaluation, it could be in neither.
        // A listing published in between may count it twice; a retry does not.
        let pending_volumes = self.pending_volume_bytes.load(Ordering::Acquire);
        let mut decision = self.handle.evaluate(self.pending_reservation_bytes());
        decision.volume_unwritten_bytes = decision
            .volume_unwritten_bytes
            .saturating_add(pending_volumes);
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

    async fn refresh_once_result(&self, kind: CacheDiskRefreshKind) -> Result<(), String> {
        let result = crate::disk_admission::cache_handle::refresh_cache_disk_admission_once(
            &self.handle,
            kind,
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

    fn try_add_pending_bytes(counter: &AtomicU64, bytes: u64) -> Result<u64, Status> {
        counter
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
        // Only the attach methods check that volumes are counted here and hold
        // what the volume's backend may write.
        if operation == DiskAllocationOperation::VolumeAttach {
            return Err(Status::internal(format!(
                "node disk admission: {} is reserved by the volume attach methods only",
                operation.as_str()
            )));
        }
        self.reserve_bytes(operation, self.reservation_bytes(requested_bytes))
    }

    /// Asks the floor check for a volume that has no file on this node yet,
    /// with its full size and no minimum. The caller holds the reservation
    /// until the file has that size, then passes it to
    /// [`Self::release_after_volume_create`]. A volume whose file is already
    /// there is counted by the refresh and must not be asked again.
    pub fn reserve_volume_attach(
        &self,
        size_bytes: u64,
    ) -> Result<DiskAdmissionReservation, Status> {
        if !self.handle.counts_volumes() {
            return Err(Status::resource_exhausted(format!(
                "node disk admission rejected {}: {}",
                DiskAllocationOperation::VolumeAttach.as_str(),
                with_action("volumes_off")
            )));
        }
        self.reserve_bytes(DiskAllocationOperation::VolumeAttach, size_bytes)
    }

    /// [`Self::reserve_volume_attach`] for a layered volume of `size_bytes`:
    /// holds all that its write files may take. Nothing is written yet at an
    /// attach, so the same release applies once its record is there.
    /// Refused while no layered root is set: its record would never be counted.
    pub fn reserve_layered_volume_attach(
        &self,
        size_bytes: u64,
    ) -> Result<DiskAdmissionReservation, Status> {
        if self.handle.counts_volumes() && !self.handle.counts_layered_volumes() {
            return Err(Status::resource_exhausted(format!(
                "node disk admission rejected {}: {}",
                DiskAllocationOperation::VolumeAttach.as_str(),
                with_action("layered_volumes_not_counted")
            )));
        }
        self.reserve_volume_attach(layered_volume_bound(size_bytes))
    }

    fn reserve_bytes(
        &self,
        operation: DiskAllocationOperation,
        reservation_bytes: u64,
    ) -> Result<DiskAdmissionReservation, Status> {
        let counter = if operation == DiskAllocationOperation::VolumeAttach {
            &self.pending_volume_bytes
        } else {
            &self.pending_reservation_bytes
        };
        let pending_after = Self::try_add_pending_bytes(counter, reservation_bytes)?;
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
                counter: Arc::clone(counter),
                amount: reservation_bytes,
                released: false,
            });
        }

        counter.fetch_sub(reservation_bytes, Ordering::AcqRel);
        tracing::warn!(
            operation_class = operation.as_str(),
            reservation_bytes,
            pending_after,
            reason = %decision.reason,
            detail = %decision.detail,
            volume_unwritten_bytes = decision.volume_unwritten_bytes,
            volumes_unknown = decision.volumes_unknown,
            unreadable_volume_entries = decision.unreadable_volume_entries,
            "disk allocation rejected"
        );
        Err(Status::resource_exhausted(format!(
            "node disk admission rejected {}: {}",
            operation.as_str(),
            with_action(refusal_name(operation, &decision))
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
        // A reservation grows on the counter it holds: its release takes the
        // whole amount from that one.
        let counter = Arc::clone(&reservation.counter);
        // Bytes on the volume counter are seen only by the volume check.
        let operation = if Arc::ptr_eq(&counter, &self.pending_volume_bytes) {
            DiskAllocationOperation::VolumeAttach
        } else {
            operation
        };
        let pending_after = Self::try_add_pending_bytes(&counter, additional_bytes)?;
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

        counter.fetch_sub(additional_bytes, Ordering::AcqRel);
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
            with_action(refusal_name(operation, &decision))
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

    /// Lists the volume files again, and lets the reservation go only once a
    /// listing has read `volume`, so that the new file is counted from the
    /// moment its reservation is not. The reservation is handed over before this
    /// returns: dropping the future, polled or not, does not release it. Call
    /// it from within a Tokio runtime.
    pub fn release_after_volume_create(
        &self,
        reservation: DiskAdmissionReservation,
        volume: VolumeEntry,
    ) -> impl Future<Output = VolumeRelease> + Send + use<> {
        let listing = self
            .handle
            .list_volume_files_then_release(Some((volume, Box::new(reservation))));
        let admission = self.clone();
        async move {
            let done = listing.await.unwrap_or_else(|error| {
                tracing::warn!(%error, "volume file listing failed after volume create");
                false
            });
            admission.emit_metrics();
            if done {
                VolumeRelease::Done
            } else {
                VolumeRelease::NotCounted
            }
        }
    }

    pub async fn refresh_after_external_allocation(&self) {
        if let Err(error) = self
            .refresh_once_result(CacheDiskRefreshKind::AfterAllocation)
            .await
        {
            tracing::warn!(%error, "fresh disk measurement failed after external allocation");
        }
    }
}

/// The name a refusal carries. One that only the volume files cause, and a
/// volume the floor turns away, say so; every other keeps the node's reason.
fn refusal_name(
    operation: DiskAllocationOperation,
    decision: &CacheDiskAdmissionDecision,
) -> &'static str {
    let real_space_admits = decision.admits(CacheDiskAllocationClass::Standard);
    match operation {
        DiskAllocationOperation::PrepareSandbox
            if decision.state == CoreCacheDiskAdmissionState::Ready =>
        {
            CacheDiskAdmissionReason::DiskCommittedToVolumes.as_str()
        }
        DiskAllocationOperation::VolumeAttach if real_space_admits && decision.volumes_unknown => {
            "volume_listing_unknown"
        }
        DiskAllocationOperation::VolumeAttach
            if real_space_admits
                || decision.reason == CacheDiskAdmissionReason::DiskAvailableBelowThreshold =>
        {
            "volume_does_not_fit"
        }
        _ => decision.reason.as_str(),
    }
}

/// `name`, followed for a volume refusal by what an operator can do about it.
fn with_action(name: &str) -> String {
    let action = match name {
        "disk_committed_to_volumes" => {
            "volume files on this node may still fill its free space, so use another node, \
             or remove unneeded volumes or add cache disk space"
        }
        "volume_listing_unknown" => {
            "no recent listing of the volume folders is complete, so check that they are \
             readable and see the node-manager log for listing warnings"
        }
        "volume_does_not_fit" => {
            "use a smaller volume or another node, or free or add cache disk space"
        }
        "volumes_off" => "volumes are off on this node, so use a node with SPACE_VOLUME_DEVICES on",
        "layered_volumes_not_counted" => {
            "this node-manager sets no layered volume root and no node setting does, so run \
             a version that sets one before attaching layered volumes"
        }
        _ => return name.to_string(),
    };
    format!("{name}; {action}")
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
