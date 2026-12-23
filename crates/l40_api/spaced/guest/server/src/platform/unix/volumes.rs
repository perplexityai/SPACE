//! `Volumes` bridge-guest service handler. Thin shim over
//! [`pplx_space_spaced_guest_volume_mount::Volumes`].

use std::sync::Arc;

use pplx_space_guest_capability::{GuestCapability, guest_capability_unsupported_status};
use pplx_space_spaced_guest_execution::DefaultOperationOwnerError;
use pplx_space_spaced_guest_protocol::proto::bridge_guest::volumes_server::Volumes as BridgeGuestVolumes;
use pplx_space_spaced_guest_protocol::proto::volumes::{
    CheckVolumeMountRequest, CheckVolumeMountResponse, MountVolumeRequest, MountVolumeResponse,
    UnmountVolumeRequest, UnmountVolumeResponse, VolumeOwner,
};
use pplx_space_spaced_guest_protocol::{
    VolumeFailure, VolumeMount, VolumeMountAftermath, VolumeMountCheck, VolumeUnmount,
    validate_check_volume_mount, validate_mount_volume, validate_unmount_volume,
};
use pplx_space_spaced_guest_volume_mount::{
    MountError, NoAnswer, SlotContent, SlotHost, VolumeError, VolumeSystem, Volumes,
};
use tonic::{Request, Response, Status};

use crate::platform::unix::SpacedGuestService;

/// The volume mounts of a guest, over the system calls it is built with.
#[derive(Clone)]
pub struct GuestVolumes(Arc<dyn Mounts>);

impl GuestVolumes {
    pub fn new(system: impl VolumeSystem + 'static) -> Self {
        Self(Arc::new(Volumes::new(system)))
    }
}

impl std::fmt::Debug for GuestVolumes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GuestVolumes").finish_non_exhaustive()
    }
}

trait Mounts: Send + Sync {
    fn check(&self, request: &VolumeMountCheck) -> Result<(), VolumeError>;
    fn mount(&self, request: &VolumeMount, host: &dyn SlotHost) -> Result<(), MountError>;
    fn unmount(&self, request: &VolumeUnmount, host: &dyn SlotHost) -> Result<(), VolumeError>;
}

impl<S: VolumeSystem> Mounts for Volumes<S> {
    fn check(&self, request: &VolumeMountCheck) -> Result<(), VolumeError> {
        Volumes::check(self, request)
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
    fn slot(&self, slot: u32) -> Result<Option<SlotContent>, NoAnswer> {
        // The call runs on the runtime, and this thread only waits for it.
        let service = self.service.clone();
        let asked = self
            .runtime
            .spawn(async move { service.host_volume_slot(slot).await });
        let answer = self
            .runtime
            .block_on(asked)
            // The call was cut off, as when the agent stops.
            .unwrap_or_else(|cut| Err(Status::cancelled(cut.to_string())));
        match answer {
            Ok(answer) => Ok(answer.content.map(|content| SlotContent {
                volume_id: content.volume_id,
                counter: content.counter,
            })),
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

/// Runs volume work off the async runtime. The work owns the admission, so a
/// caller that goes away does not end it early and an update waits for it.
async fn run<T, E>(
    admission: impl Send + 'static,
    stopped: VolumeFailure,
    work: impl FnOnce() -> Result<T, E> + Send + 'static,
) -> Result<T, Status>
where
    T: Send + 'static,
    E: Into<Refusal> + Send + 'static,
{
    let outcome = tokio::task::spawn_blocking(move || {
        let _admission = admission;
        work()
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
        let execution = self.inner.execution.clone();
        // A guest that cannot name the owner cannot take a new volume, so
        // that is asked first and the path is not read.
        let owner = run(admission, VolumeFailure::MountFailed, move || {
            let owner = default_owner(execution.default_operation_owner())?;
            volumes.0.check(&check)?;
            Ok::<_, Refusal>(owner)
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
        let host = self.slot_host();
        run(admission, VolumeFailure::MountFailed, move || {
            volumes.0.mount(&mount, &host)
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
        let host = self.slot_host();
        run(admission, VolumeFailure::UnmountFailed, move || {
            volumes.0.unmount(&unmount, &host)
        })
        .await?;
        Ok(Response::new(UnmountVolumeResponse {}))
    }
}

#[cfg(test)]
mod tests;
