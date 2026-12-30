//! `Volumes` bridge-guest service handler. Thin shim over
//! [`pplx_space_spaced_guest_volume_mount::Volumes`].

use std::sync::Arc;

use pplx_space_guest_capability::{GuestCapability, guest_capability_unsupported_status};
use pplx_space_spaced_guest_execution::DefaultOperationOwnerError;
use pplx_space_spaced_guest_protocol::proto::bridge_guest::volumes_server::Volumes as BridgeGuestVolumes;
use pplx_space_spaced_guest_protocol::proto::volumes::{
    CheckVolumeMountRequest, CheckVolumeMountResponse, MountVolumeRequest, MountVolumeResponse,
    UnmountVolumeRequest, UnmountVolumeResponse, VolumeOwner, VolumeSlotContent, VolumeSlotState,
};
use pplx_space_spaced_guest_protocol::{
    VolumeFailure, VolumeMount, VolumeMountAftermath, VolumeMountCheck, VolumeUnmount,
    validate_check_volume_mount, validate_mount_volume, validate_unmount_volume,
};
use pplx_space_spaced_guest_volume_mount::{
    MountError, NoAnswer, SlotAnswer, SlotContent, SlotHost, SlotState, VolumeError, VolumeSystem,
    Volumes,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tonic::{Request, Response, Status};

use crate::platform::unix::SpacedGuestService;

/// The most volume calls that run at one time, a check, a mount or an
/// unmount each. A call runs on a thread of the blocking pool to its end,
/// also after its caller left, and may wait there for the host or for the
/// call in progress. So the calls that run are counted, and a call over the
/// bound is refused at once: a call that waited for a place would hold its
/// request with no bound, and its caller could not tell it from one that
/// runs.
pub(super) const MAX_CONCURRENT_VOLUME_CALLS: usize = 8;

/// The volume mounts of a guest, over the system calls it is built with.
#[derive(Clone)]
pub struct GuestVolumes {
    mounts: Arc<dyn Mounts>,
    /// One permit for each call that runs.
    calls: Arc<Semaphore>,
}

impl GuestVolumes {
    pub fn new(system: impl VolumeSystem + 'static) -> Self {
        Self::over(Arc::new(Volumes::new(system)))
    }

    fn over(mounts: Arc<dyn Mounts>) -> Self {
        Self {
            mounts,
            calls: Arc::new(Semaphore::new(MAX_CONCURRENT_VOLUME_CALLS)),
        }
    }

    /// Gives one call its place among the calls that run, or refuses it
    /// before any of its work when [`MAX_CONCURRENT_VOLUME_CALLS`] run.
    fn admit(&self) -> Result<AdmittedCall, Status> {
        let place = Arc::clone(&self.calls).try_acquire_owned().map_err(|_| {
            crate::platform::unix::refused(Status::resource_exhausted(
                "too many concurrent volume calls",
            ))
        })?;
        Ok(AdmittedCall {
            mounts: Arc::clone(&self.mounts),
            _place: place,
        })
    }
}

/// A volume call that has its place. Only [`run`] reaches the mounts through
/// it, so no volume work starts without a place, and the place is given back
/// when the work ends.
struct AdmittedCall {
    mounts: Arc<dyn Mounts>,
    _place: OwnedSemaphorePermit,
}

impl std::fmt::Debug for GuestVolumes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GuestVolumes").finish_non_exhaustive()
    }
}

trait Mounts: Send + Sync {
    /// `first` is run when the check has its turn, before it reads the
    /// guest.
    fn check(
        &self,
        request: &VolumeMountCheck,
        first: &mut dyn FnMut() -> Result<(), Refusal>,
    ) -> Result<(), Refusal>;
    fn mount(&self, request: &VolumeMount, host: &dyn SlotHost) -> Result<(), MountError>;
    fn unmount(&self, request: &VolumeUnmount, host: &dyn SlotHost) -> Result<(), VolumeError>;
}

impl<S: VolumeSystem> Mounts for Volumes<S> {
    fn check(
        &self,
        request: &VolumeMountCheck,
        first: &mut dyn FnMut() -> Result<(), Refusal>,
    ) -> Result<(), Refusal> {
        Volumes::check_at_turn(self, request, first)
    }

    fn mount(&self, request: &VolumeMount, host: &dyn SlotHost) -> Result<(), MountError> {
        Volumes::mount(self, request, host)
    }

    fn unmount(&self, request: &VolumeUnmount, host: &dyn SlotHost) -> Result<(), VolumeError> {
        Volumes::unmount(self, request, host)
    }
}

/// The host of this guest, asked over the bridge by volume work, which runs
/// off the async runtime and may block.
struct BridgeSlotHost {
    service: SpacedGuestService,
    runtime: tokio::runtime::Handle,
}

impl SlotHost for BridgeSlotHost {
    /// Every failure of the call is "no answer": a host that is away, one
    /// that does not know the question, and one that is too slow.
    fn slot(&self, slot: u32, left: Option<std::time::Duration>) -> Result<SlotAnswer, NoAnswer> {
        // The call runs on the runtime, and this thread only waits for it.
        let service = self.service.clone();
        // Set here, so that a question that starts late has no more time.
        let until = left.and_then(|left| tokio::time::Instant::now().checked_add(left));
        // The bridge has its own limit; the shorter of the two ends the
        // question. One that is dropped gives back its place among the
        // calls to the host.
        let asked = self
            .runtime
            .spawn(async move { service.host_volume_slot(slot, until).await });
        let answer = self
            .runtime
            .block_on(asked)
            // The call was cut off, as when the agent stops.
            .unwrap_or_else(|cut| Err(Status::cancelled(cut.to_string())));
        match answer {
            Ok(answer) if answer.vm_run_id.is_empty() => {
                tracing::warn!(slot, "the host did not say which VM runs");
                Err(NoAnswer)
            }
            Ok(answer) => answer
                .content
                .map(slot_content)
                .transpose()
                .map(|content| SlotAnswer {
                    vm_run_id: answer.vm_run_id,
                    content,
                })
                .inspect_err(|NoAnswer| {
                    tracing::warn!(
                        slot,
                        "the host did not say whether the volume in the slot may be mounted"
                    );
                }),
            Err(status) => {
                tracing::warn!(
                    slot,
                    code = ?status.code(),
                    "the host did not say what the volume slot holds"
                );
                Err(NoAnswer)
            }
        }
    }
}

/// What the host said a slot holds. An answer that does not say whether the
/// volume may be mounted, or says it in a way this guest does not know, is no
/// answer: the guest neither mounts nor unmounts on it.
fn slot_content(content: VolumeSlotContent) -> Result<SlotContent, NoAnswer> {
    let state = match content.state() {
        VolumeSlotState::Mountable => SlotState::Mountable,
        VolumeSlotState::Leaving => SlotState::Leaving,
        VolumeSlotState::Unspecified => return Err(NoAnswer),
    };
    Ok(SlotContent {
        volume_id: content.volume_id,
        attachment_id: content.attachment_id,
        state,
    })
}

/// Why volume work was refused or failed: the reason, words for people that
/// hold no guest path, and what a failed mount left in the guest.
struct Refusal(VolumeFailure, &'static str, VolumeMountAftermath);

impl Refusal {
    /// A refusal of work that is no mount, or that mounted nothing.
    fn new(failure: VolumeFailure, message: &'static str) -> Self {
        let nothing = VolumeMountAftermath {
            path_bound: None,
            undo_complete: None,
        };
        Self(failure, message, nothing)
    }
}

impl From<VolumeError> for Refusal {
    fn from(error: VolumeError) -> Self {
        Self::new(error.failure(), error.message())
    }
}

impl From<MountError> for Refusal {
    fn from(error: MountError) -> Self {
        Self(error.failure(), error.message(), error.aftermath())
    }
}

/// Runs the volume work of an admitted call off the async runtime. The work
/// owns the admission and the place of the call, so a caller that goes away
/// does not end it early, an update waits for it, and its place is taken
/// until it ends.
async fn run<T, E>(
    call: AdmittedCall,
    admission: impl Send + 'static,
    stopped: VolumeFailure,
    work: impl FnOnce(&dyn Mounts) -> Result<T, E> + Send + 'static,
) -> Result<T, Status>
where
    T: Send + 'static,
    E: Into<Refusal> + Send + 'static,
{
    let outcome = tokio::task::spawn_blocking(move || {
        let _admission = admission;
        // The place moves in with the mounts and is given back here, when
        // the work has ended.
        let AdmittedCall { mounts, _place } = call;
        work(mounts.as_ref())
    })
    .await;
    match outcome {
        Ok(Ok(answer)) => Ok(answer),
        Ok(Err(error)) => {
            let Refusal(failure, message, aftermath) = error.into();
            tracing::warn!(reason = failure.as_str(), "guest volume request failed");
            let mut status = failure.status(message);
            aftermath.write_to(&mut status);
            Err(status)
        }
        Err(_) => Err(stopped.status("the volume work stopped before it answered")),
    }
}

/// The owner a new volume for this guest gets, from the lookup of the user a
/// process runs as when its start names none.
fn default_owner(
    lookup: Result<(u32, u32), DefaultOperationOwnerError>,
) -> Result<VolumeOwner, Refusal> {
    match lookup {
        Ok((uid, gid)) => Ok(VolumeOwner { uid, gid }),
        Err(DefaultOperationOwnerError::NotFound(_)) => Err(Refusal::new(
            VolumeFailure::DefaultUserNotFound,
            "this guest has no account for its default user",
        )),
        Err(error) => {
            tracing::warn!(%error, "the default user of the guest could not be looked up");
            Err(Refusal::new(
                VolumeFailure::MountFailed,
                "the default user of the guest could not be looked up",
            ))
        }
    }
}

impl SpacedGuestService {
    fn volumes(&self) -> Result<GuestVolumes, Status> {
        self.inner.volumes.clone().ok_or_else(|| {
            guest_capability_unsupported_status(
                GuestCapability::VolumeMount,
                "this guest cannot mount volumes",
            )
        })
    }

    fn slot_host(&self) -> BridgeSlotHost {
        BridgeSlotHost {
            service: self.clone(),
            runtime: tokio::runtime::Handle::current(),
        }
    }
}

#[tonic::async_trait]
impl BridgeGuestVolumes for SpacedGuestService {
    async fn check_mount(
        &self,
        request: Request<CheckVolumeMountRequest>,
    ) -> Result<Response<CheckVolumeMountResponse>, Status> {
        let volumes = self.volumes()?;
        self.require_ready()?;
        let admission = self.inner.execution.admit_external_operation()?;
        let check = validate_check_volume_mount(request.into_inner())?;
        let call = volumes.admit()?;
        let execution = self.inner.execution.clone();
        // A guest that cannot name the owner cannot take a new volume, so
        // that is asked before the path is read, with no lock held: a lookup
        // that stalls stops no other volume call.
        let owner = run(call, admission, VolumeFailure::MountFailed, move |mounts| {
            let mut owner = None;
            mounts.check(&check, &mut || {
                owner = Some(default_owner(execution.default_operation_owner())?);
                Ok(())
            })?;
            owner.ok_or_else(|| {
                Refusal::new(
                    VolumeFailure::MountFailed,
                    "the default user of the guest was not looked up",
                )
            })
        })
        .await?;
        Ok(Response::new(CheckVolumeMountResponse {
            owner: Some(owner),
        }))
    }

    async fn mount(
        &self,
        request: Request<MountVolumeRequest>,
    ) -> Result<Response<MountVolumeResponse>, Status> {
        let volumes = self.volumes()?;
        self.require_ready()?;
        let admission = self.inner.execution.admit_external_operation()?;
        let mount = validate_mount_volume(request.into_inner())?;
        let call = volumes.admit()?;
        let host = self.slot_host();
        run(call, admission, VolumeFailure::MountFailed, move |mounts| {
            mounts.mount(&mount, &host)
        })
        .await?;
        Ok(Response::new(MountVolumeResponse {}))
    }

    async fn unmount(
        &self,
        request: Request<UnmountVolumeRequest>,
    ) -> Result<Response<UnmountVolumeResponse>, Status> {
        let volumes = self.volumes()?;
        self.require_ready()?;
        let admission = self.inner.execution.admit_external_operation()?;
        let unmount = validate_unmount_volume(request.into_inner())?;
        let call = volumes.admit()?;
        let host = self.slot_host();
        run(
            call,
            admission,
            VolumeFailure::UnmountFailed,
            move |mounts| mounts.unmount(&unmount, &host),
        )
        .await?;
        Ok(Response::new(UnmountVolumeResponse {}))
    }
}

#[cfg(test)]
mod tests;
