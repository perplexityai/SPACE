//! The two volume calls of a worker: the checks a request passes before it is
//! sent, what a reply means for the volume, and the calls themselves. Each
//! call is sent once. A caller that gets no clear answer is told that the
//! outcome is unknown; it never learns that from a second send.
//!
//! Each call has a time limit, which its caller gives. The worker is told the
//! limit as the deadline of the call, and the client waits no longer than the
//! limit itself. The bearer token is read inside the limit too: a call whose
//! token is not read in time is not sent. No answer inside the limit is an
//! unknown outcome.
use std::collections::HashSet;
use std::time::{Duration, Instant};

use pplx_space_bearer_token::{SpaceBearerToken, space_bearer_metadata};
use pplx_space_guest_process::{normalize_volume_mount_subpath, validate_volume_mount_paths};
use pplx_space_node_mgr_client::proto::VolumeLayer;
use tokio::sync::Semaphore;
use tonic::metadata::{Ascii, MetadataValue};

use crate::connected::RuntimeClient;
use crate::proto::{
    AttachMount, AttachVolumeRequest, AttachVolumeResponse, DetachVolumeRequest,
    DetachVolumeResponse, VolumeAccess, VolumeCleanupEvidence,
    attach_volume_response::Outcome as AttachOutcome,
    detach_volume_response::Outcome as DetachOutcome,
};

/// Why a volume request is not sent. It names the field, says what is wrong
/// with the layers, or says that the time limit is zero, and never carries the
/// text of a guest path.
#[derive(Debug, Clone, Copy, Eq, PartialEq, thiserror::Error)]
pub enum VolumeRequestError {
    #[error("missing {0}")]
    Missing(&'static str),
    #[error("unsupported volume access {0}")]
    UnsupportedAccess(i32),
    #[error("path is not a canonical absolute guest path below the root")]
    InvalidPath,
    #[error("subpath is not a canonical relative path")]
    InvalidSubpath,
    #[error("{0} is not a UUID in lower case with hyphens")]
    NotAUuid(&'static str),
    #[error("fencing_token is 0 or above the largest signed 64-bit value")]
    InvalidFencingToken,
    #[error("size_limit_mib is not from 1 to 524288")]
    InvalidSizeLimit,
    #[error("no layer is named and first_file is not set")]
    NoLayerWithoutFirstFile,
    #[error("first_file is set and layers are named")]
    LayersWithFirstFile,
    #[error("first_file is set and filesystem_uuid is not empty")]
    FilesystemUuidWithFirstFile,
    #[error("no mount is named")]
    NoMounts,
    #[error("more than 32 mounts are named")]
    TooManyMounts,
    #[error("{0} is named twice")]
    Duplicate(&'static str),
    #[error("give mount_ids or all_mounts, exactly one of the two")]
    MountSelection,
    #[error("layers: {0}")]
    Layers(&'static str),
    #[error("the time limit is zero")]
    ZeroTimeLimit,
}

/// The longest time limit of a volume call. A longer one is cut to this: the
/// deadline header of a call cannot carry every duration.
const MAX_CALL_TIME: Duration = Duration::from_secs(60 * 60);

/// The most layers an attach request may name.
const MAX_VOLUME_LAYERS: usize = 255;

/// The most mounts one attach or detach request may name.
const MAX_MOUNTS: usize = 32;

/// The largest size an attach request may give for a new file.
const MAX_SIZE_LIMIT_MIB: u64 = 524_288;

/// The reason a failed attach leaves on its volume. [`Self::as_str`] is stable.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum AttachFailureReason {
    DeviceAttachFailed,
    MountFailed,
    AttachOutcomeUnknown,
}

impl AttachFailureReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::DeviceAttachFailed => "device_attach_failed",
            Self::MountFailed => "mount_failed",
            Self::AttachOutcomeUnknown => "attach_outcome_unknown",
        }
    }
}

fn present(value: &str, field: &'static str) -> Result<(), VolumeRequestError> {
    if value.is_empty() {
        return Err(VolumeRequestError::Missing(field));
    }
    Ok(())
}

// The one text form a UUID has on this wire, so that two spellings of one
// volume or file system never compare unequal.
fn lower_hyphenated_uuid(value: &str, field: &'static str) -> Result<(), VolumeRequestError> {
    uuid_shape(value, field)?;
    // The nil UUID names nothing.
    if value == "00000000-0000-0000-0000-000000000000" {
        return Err(VolumeRequestError::NotAUuid(field));
    }
    Ok(())
}

// The text form alone, which a caller older than `attachment_id` is held to:
// the nil UUID was always taken from it.
fn uuid_shape(value: &str, field: &'static str) -> Result<(), VolumeRequestError> {
    present(value, field)?;
    let well_formed = value.len() == 36
        && value.bytes().enumerate().all(|(index, byte)| match index {
            8 | 13 | 18 | 23 => byte == b'-',
            _ => matches!(byte, b'0'..=b'9' | b'a'..=b'f'),
        });
    if well_formed {
        Ok(())
    } else {
        Err(VolumeRequestError::NotAUuid(field))
    }
}

fn check_layers(layers: &[VolumeLayer]) -> Result<(), VolumeRequestError> {
    use VolumeRequestError::Layers;

    if layers.len() > MAX_VOLUME_LAYERS {
        return Err(Layers("more than 255 layers"));
    }
    let mut named = HashSet::with_capacity(layers.len());
    let mut below = "";
    let mut below_in_s3 = true;
    for layer in layers {
        lower_hyphenated_uuid(&layer.layer_id, "layer_id")?;
        lower_hyphenated_uuid(&layer.origin_volume_id, "origin_volume_id")?;
        if layer.parent_layer_id != below {
            return Err(Layers(
                "a layer's parent is not the layer before it, or the first has one",
            ));
        }
        below = &layer.layer_id;
        if layer.in_s3 && !below_in_s3 {
            return Err(Layers("a layer is in S3 above one that is not"));
        }
        below_in_s3 = layer.in_s3;
        lower_hyphenated_uuid(&layer.source_node_id, "source_node_id")?;
        let digest = layer.content_sha256.as_bytes();
        if digest.len() != 64
            || !digest
                .iter()
                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        {
            return Err(Layers("content_sha256 is not 64 lower-case hex digits"));
        }
        if layer.s3_bucket.is_empty() || layer.s3_key.is_empty() {
            return Err(Layers("a layer has no bucket or key"));
        }
        if !named.insert(&layer.layer_id) {
            return Err(Layers("a layer is named twice"));
        }
    }
    Ok(())
}

fn proves_unused(cleanup: Option<VolumeCleanupEvidence>) -> bool {
    cleanup.is_some_and(|proof| proof.disconnected && proof.never_exposed_to_workload)
}

fn check_mounts(mounts: &[AttachMount]) -> Result<(), VolumeRequestError> {
    if mounts.is_empty() {
        return Err(VolumeRequestError::NoMounts);
    }
    if mounts.len() > MAX_MOUNTS {
        return Err(VolumeRequestError::TooManyMounts);
    }
    let mut ids = HashSet::new();
    let mut paths = HashSet::new();
    for mount in mounts {
        lower_hyphenated_uuid(&mount.mount_id, "mount_id")?;
        if !ids.insert(mount.mount_id.as_str()) {
            return Err(VolumeRequestError::Duplicate("mount_id"));
        }
        if !matches!(mount.access(), VolumeAccess::Read | VolumeAccess::Write) {
            return Err(VolumeRequestError::UnsupportedAccess(mount.access));
        }
        let canonical = validate_volume_mount_paths(&[&mount.path], &[])
            .map_err(|_| VolumeRequestError::InvalidPath)?;
        if canonical.first().map(|path| path.expose()) != Some(mount.path.as_str()) {
            return Err(VolumeRequestError::InvalidPath);
        }
        if !paths.insert(mount.path.as_str()) {
            return Err(VolumeRequestError::Duplicate("path"));
        }
        if let Some(subpath) = mount.subpath.as_deref() {
            let canonical = normalize_volume_mount_subpath(subpath)
                .map_err(|_| VolumeRequestError::InvalidSubpath)?;
            if canonical.expose() != subpath {
                return Err(VolumeRequestError::InvalidSubpath);
            }
        }
    }
    Ok(())
}

impl AttachVolumeRequest {
    /// The field this request sets that no worker reads yet. Serving the attach
    /// without it would begin the write file in a way the caller did not ask for.
    pub fn unread_field(&self) -> Option<&'static str> {
        if self.write_start != 0 {
            Some("write_start")
        } else if !self.go_on_from_attachment_id.is_empty() {
            Some("go_on_from_attachment_id")
        } else if self.discard_unsaved_writes {
            Some("discard_unsaved_writes")
        } else {
            None
        }
    }

    /// True for a well-formed request of a caller that predates `attachment_id`
    /// and `mounts`: the fields such a caller sends pass their checks, and every
    /// newer field is absent. The path, access and subpath it also sends are no
    /// longer read. [`Self::validate`] refuses this request.
    pub fn predates_attachment_id(&self) -> bool {
        let old_fields = Self {
            operation_id: self.operation_id.clone(),
            sandbox_id: self.sandbox_id.clone(),
            volume_id: self.volume_id.clone(),
            slot: self.slot,
            filesystem_uuid: self.filesystem_uuid.clone(),
            ..Default::default()
        };
        *self == old_fields
            && present(&self.operation_id, "operation_id").is_ok()
            && present(&self.sandbox_id, "sandbox_id").is_ok()
            && uuid_shape(&self.volume_id, "volume_id").is_ok()
            && uuid_shape(&self.filesystem_uuid, "filesystem_uuid").is_ok()
    }

    /// Checks what the worker would refuse as malformed: the IDs are present,
    /// the volume and, when given, its file system are named by UUID, each mount is named
    /// once with its path, its access is READ or WRITE, and its path and subpath
    /// are already in the canonical form the public API admits. Whether the slot exists is the worker's
    /// answer, not a check here. Protected paths and paths that overlap are
    /// still the caller's or the worker's to refuse. The attachment and the
    /// start are named by UUID, the fencing token and the size of a new file
    /// are in range, and each layer is well formed, named once and the parent
    /// of the next. Either layers are named, or `first_file` is set and no file
    /// system is named.
    pub fn validate(&self) -> Result<(), VolumeRequestError> {
        present(&self.operation_id, "operation_id")?;
        present(&self.sandbox_id, "sandbox_id")?;
        lower_hyphenated_uuid(&self.volume_id, "volume_id")?;
        if !self.filesystem_uuid.is_empty() {
            lower_hyphenated_uuid(&self.filesystem_uuid, "filesystem_uuid")?;
        }
        check_mounts(&self.mounts)?;
        lower_hyphenated_uuid(&self.attachment_id, "attachment_id")?;
        if self.fencing_token == 0 || self.fencing_token > i64::MAX.unsigned_abs() {
            return Err(VolumeRequestError::InvalidFencingToken);
        }
        lower_hyphenated_uuid(&self.activation_attempt_id, "activation_attempt_id")?;
        lower_hyphenated_uuid(&self.vm_run_id, "vm_run_id")?;
        if !(1..=MAX_SIZE_LIMIT_MIB).contains(&self.size_limit_mib) {
            return Err(VolumeRequestError::InvalidSizeLimit);
        }
        check_layers(&self.layers)?;
        match (self.first_file, self.layers.is_empty()) {
            (false, true) => Err(VolumeRequestError::NoLayerWithoutFirstFile),
            (true, false) => Err(VolumeRequestError::LayersWithFirstFile),
            (true, true) if !self.filesystem_uuid.is_empty() => {
                Err(VolumeRequestError::FilesystemUuidWithFirstFile)
            }
            _ => Ok(()),
        }
    }
}

impl DetachVolumeRequest {
    /// As [`AttachVolumeRequest::predates_attachment_id`].
    pub fn predates_attachment_id(&self) -> bool {
        let old_fields = Self {
            operation_id: self.operation_id.clone(),
            sandbox_id: self.sandbox_id.clone(),
            volume_id: self.volume_id.clone(),
            attach_operation_id: self.attach_operation_id.clone(),
            ..Default::default()
        };
        *self == old_fields
            && present(&self.operation_id, "operation_id").is_ok()
            && present(&self.sandbox_id, "sandbox_id").is_ok()
            && uuid_shape(&self.volume_id, "volume_id").is_ok()
            && present(&self.attach_operation_id, "attach_operation_id").is_ok()
    }

    pub fn validate(&self) -> Result<(), VolumeRequestError> {
        present(&self.operation_id, "operation_id")?;
        present(&self.sandbox_id, "sandbox_id")?;
        lower_hyphenated_uuid(&self.volume_id, "volume_id")?;
        present(&self.attach_operation_id, "attach_operation_id")?;
        lower_hyphenated_uuid(&self.attachment_id, "attachment_id")?;
        lower_hyphenated_uuid(&self.vm_run_id, "vm_run_id")?;
        lower_hyphenated_uuid(&self.activation_attempt_id, "activation_attempt_id")?;
        // An empty request never takes the disk out.
        if self.all_mounts != self.mount_ids.is_empty() {
            return Err(VolumeRequestError::MountSelection);
        }
        if self.mount_ids.len() > MAX_MOUNTS {
            return Err(VolumeRequestError::TooManyMounts);
        }
        let mut ids = HashSet::new();
        for mount_id in &self.mount_ids {
            lower_hyphenated_uuid(mount_id, "mount_id")?;
            if !ids.insert(mount_id) {
                return Err(VolumeRequestError::Duplicate("mount_id"));
            }
        }
        Ok(())
    }
}

impl AttachVolumeResponse {
    /// The reason to record on the volume. `None` with an outcome other than
    /// ATTACHED is a refusal of this request, and no proof that the worker never
    /// took a step for it: a repeat of an attach whose answer was lost can read
    /// ATTACHMENT_ENDED, WRONG_START, STALE_TOKEN or WRONG_VM. On a later call
    /// that adds mounts, a reason is about the new path and is not to be
    /// recorded on the volume.
    pub fn failure_reason(&self) -> Option<AttachFailureReason> {
        match self.outcome() {
            AttachOutcome::DeviceAttachFailed => Some(AttachFailureReason::DeviceAttachFailed),
            AttachOutcome::MountFailed | AttachOutcome::MountUndoFailed => {
                Some(AttachFailureReason::MountFailed)
            }
            AttachOutcome::AttachOutcomeUnknown | AttachOutcome::Unspecified => {
                Some(AttachFailureReason::AttachOutcomeUnknown)
            }
            AttachOutcome::Attached
            | AttachOutcome::LiveAttachUnsupported
            | AttachOutcome::SandboxNotRunning
            | AttachOutcome::SlotOutOfRange
            | AttachOutcome::SlotTaken
            | AttachOutcome::VolumeAlreadyAttached
            | AttachOutcome::ReadOnly
            | AttachOutcome::PathNotEmpty
            | AttachOutcome::AttachmentEnded
            | AttachOutcome::WrongStart
            | AttachOutcome::StaleToken
            | AttachOutcome::LayerMissingOrMismatch
            | AttachOutcome::OldRecord
            | AttachOutcome::FirstFileMismatch
            | AttachOutcome::MountConflict
            | AttachOutcome::AllMountsReadOnly
            | AttachOutcome::WrongVm => None,
        }
    }

    /// True only when the attach did not succeed and the worker proves both
    /// that the disk is in no slot and that the workload never reached it.
    /// A volume that another attachment holds and an unknown outcome are
    /// never proof, whatever evidence comes along; nor are an ended
    /// attachment, another start or VM, a stale token, a bad layer, an old record, a
    /// `first_file` or mount conflict, or a mount that could not be undone. A worker that predates
    /// the call sends no evidence, so its refusal is no proof either.
    ///
    /// The answer tells of this operation at the time of the answer. It is
    /// no proof of who holds the volume now.
    pub fn safe_to_reuse(&self) -> bool {
        matches!(
            self.outcome(),
            AttachOutcome::DeviceAttachFailed
                | AttachOutcome::MountFailed
                | AttachOutcome::LiveAttachUnsupported
                | AttachOutcome::SandboxNotRunning
                | AttachOutcome::SlotOutOfRange
                | AttachOutcome::SlotTaken
                | AttachOutcome::ReadOnly
                | AttachOutcome::PathNotEmpty
        ) && proves_unused(self.cleanup)
    }
}

impl DetachVolumeResponse {
    /// True only when the worker says that the disk is in no slot of the
    /// sandbox: after a detach, or when it found no such attachment.
    ///
    /// The answer tells of this operation at the time of the answer. It is
    /// no proof of who holds the volume now.
    pub fn disconnected(&self) -> bool {
        matches!(
            self.outcome(),
            DetachOutcome::Detached | DetachOutcome::AttachmentNotFound
        ) && self.cleanup.is_some_and(|proof| proof.disconnected)
    }
}

// An older worker does not know the method, which is a refusal. Every other
// error, and a reply with no outcome this build knows, may hide an attach
// that happened.
fn attach_reply(
    result: Result<tonic::Response<AttachVolumeResponse>, tonic::Status>,
) -> AttachVolumeResponse {
    let outcome = match result {
        Ok(reply) if reply.get_ref().outcome() != AttachOutcome::Unspecified => {
            return reply.into_inner();
        }
        Err(status) if status.code() == tonic::Code::Unimplemented => {
            AttachOutcome::LiveAttachUnsupported
        }
        _ => AttachOutcome::AttachOutcomeUnknown,
    };
    AttachVolumeResponse {
        outcome: outcome.into(),
        cleanup: None,
    }
}

fn detach_reply(
    result: Result<tonic::Response<DetachVolumeResponse>, tonic::Status>,
) -> DetachVolumeResponse {
    let outcome = match result {
        Ok(reply) if reply.get_ref().outcome() != DetachOutcome::Unspecified => {
            return reply.into_inner();
        }
        Err(status) if status.code() == tonic::Code::Unimplemented => {
            DetachOutcome::LiveAttachUnsupported
        }
        _ => DetachOutcome::DetachOutcomeUnknown,
    };
    DetachVolumeResponse {
        outcome: outcome.into(),
        cleanup: None,
    }
}

/// A read that stalls keeps its thread, so only this many run at once.
const MAX_TOKEN_READS: usize = 4;
/// One permit for each token read of this process, held until the read ends.
static TOKEN_READS: Semaphore = Semaphore::const_new(MAX_TOKEN_READS);

/// Reads the bearer token of `kind` on the blocking pool and waits for it no
/// longer than `time_left`, the wait for a free read included. A read of the
/// token file can stall, and a timer cannot cut short a read that runs inside
/// the future it times. The result of a read that ends late is dropped.
async fn bearer_token_within(
    kind: SpaceBearerToken,
    time_left: Duration,
) -> Result<MetadataValue<Ascii>, tonic::Status> {
    let read = async {
        let permit = TOKEN_READS.acquire().await;
        tokio::task::spawn_blocking(move || {
            // Held by the thread of the read, also when no one waits for it.
            let _permit = permit;
            space_bearer_metadata(kind)
        })
        .await
    };
    let unattached = |error: &dyn std::fmt::Display| {
        tonic::Status::unavailable(format!(
            "failed to attach {} bearer token: {error}",
            kind.as_str()
        ))
    };
    match tokio::time::timeout(time_left, read).await {
        Ok(Ok(Ok(token))) => Ok(token),
        Ok(Ok(Err(error))) => Err(unattached(&error)),
        Ok(Err(error)) => Err(unattached(&error)),
        Err(_) => Err(tonic::Status::deadline_exceeded(
            "no bearer token inside the time limit",
        )),
    }
}

/// Sends one request once, with `time_left` as the deadline of the call and as
/// the longest wait of this function. The bearer token of `kind` is read first,
/// inside that limit, and put on the request, so `client` must not attach one.
/// `send` is the call of `client` that takes the request.
///
/// A `time_left` of zero is an error, and nothing is sent. A `time_left` above
/// [`MAX_CALL_TIME`] is cut to it. A token that is not read in time gives the
/// status DEADLINE_EXCEEDED, and one that cannot be read gives UNAVAILABLE;
/// the request is then not sent. No answer in time gives DEADLINE_EXCEEDED.
/// Each call reads these as it reads a lost reply.
async fn send_once<'c, Client, Request, Reply, Call>(
    client: &'c mut Client,
    kind: SpaceBearerToken,
    request: Request,
    time_left: Duration,
    send: impl FnOnce(&'c mut Client, tonic::Request<Request>) -> Call,
) -> Result<Result<tonic::Response<Reply>, tonic::Status>, VolumeRequestError>
where
    Call: Future<Output = Result<tonic::Response<Reply>, tonic::Status>>,
{
    if time_left.is_zero() {
        return Err(VolumeRequestError::ZeroTimeLimit);
    }
    let time_left = time_left.min(MAX_CALL_TIME);
    let started = Instant::now();
    let token = match bearer_token_within(kind, time_left).await {
        Ok(token) => token,
        Err(status) => return Ok(Err(status)),
    };
    let wait = time_left.saturating_sub(started.elapsed());
    if wait.is_zero() {
        return Ok(Err(tonic::Status::deadline_exceeded(
            "no time left after the bearer token was read",
        )));
    }
    let mut call = tonic::Request::new(request);
    call.set_timeout(time_left);
    call.metadata_mut().insert("authorization", token);
    Ok(tokio::time::timeout(wait, send(client, call))
        .await
        .unwrap_or_else(|_| {
            Err(tonic::Status::deadline_exceeded(
                "no answer inside the time limit",
            ))
        }))
}

impl RuntimeClient {
    /// Checks the request and sends it once, with `time_left` as the deadline
    /// of the call and as the longest this function waits. An error means
    /// that nothing was sent: the request failed its check, or `time_left` is
    /// zero. A worker that predates the call answers LIVE_ATTACH_UNSUPPORTED.
    /// No answer in time and a lost or unreadable reply answer
    /// ATTACH_OUTCOME_UNKNOWN, after which only the same request to the same
    /// worker can tell what happened.
    pub async fn attach_volume_once(
        &mut self,
        request: AttachVolumeRequest,
        time_left: Duration,
    ) -> Result<AttachVolumeResponse, VolumeRequestError> {
        request.validate()?;
        let (mut worker, kind) = self.worker_without_token();
        let sent = send_once(&mut worker, kind, request, time_left, |worker, call| {
            worker.attach_volume(call)
        });
        Ok(attach_reply(sent.await?))
    }

    /// As [`Self::attach_volume_once`]: no answer in time and a lost reply
    /// never mean "detached".
    pub async fn detach_volume_once(
        &mut self,
        request: DetachVolumeRequest,
        time_left: Duration,
    ) -> Result<DetachVolumeResponse, VolumeRequestError> {
        request.validate()?;
        let (mut worker, kind) = self.worker_without_token();
        let sent = send_once(&mut worker, kind, request, time_left, |worker, call| {
            worker.detach_volume(call)
        });
        Ok(detach_reply(sent.await?))
    }
}

macro_rules! node_volume_calls_sent_once {
    ($($once:ident => $method:ident, $request:ty, $response:ty;)*) => {
        impl RuntimeClient {
            $(
                /// Sends the request once, with `time_left` as the deadline
                /// of the call, and never again. An error status, or none in
                /// time, leaves the result not known. The outer error means
                /// that nothing was sent.
                pub async fn $once(
                    &mut self,
                    request: $request,
                    time_left: Duration,
                ) -> Result<Result<tonic::Response<$response>, tonic::Status>, VolumeRequestError> {
                    let (mut worker, kind) = self.worker_without_token();
                    send_once(&mut worker, kind, request, time_left, |worker, call| {
                        worker.$method(call)
                    })
                    .await
                }
            )*
        }
    };
}

node_volume_calls_sent_once! {
    settle_volume_attachments_once => settle_volume_attachments,
        pplx_space_node_mgr_client::proto::SettleVolumeAttachmentsRequest,
        pplx_space_node_mgr_client::proto::SettleVolumeAttachmentsResponse;
    list_held_volume_files_once => list_held_volume_files,
        pplx_space_node_mgr_client::proto::ListHeldVolumeFilesRequest,
        pplx_space_node_mgr_client::proto::ListHeldVolumeFilesResponse;
    attach_running_sandbox_volume_once => attach_running_sandbox_volume,
        pplx_space_sbx_mgr_client::proto::AttachSandboxVolumeRequest,
        pplx_space_sbx_mgr_client::proto::AttachSandboxVolumeResponse;
    release_volume_once => release_volume,
        pplx_space_node_mgr_client::proto::ReleaseVolumeRequest,
        pplx_space_node_mgr_client::proto::ReleaseVolumeResponse;
    test_sandbox_save_once => test_sandbox_save,
        pplx_space_node_mgr_client::proto::TestSandboxSaveRequest,
        pplx_space_node_mgr_client::proto::TestSandboxSaveResponse;
    seal_sandbox_volumes_once => seal_sandbox_volumes,
        pplx_space_node_mgr_client::proto::SealSandboxVolumesRequest,
        pplx_space_node_mgr_client::proto::SealSandboxVolumesResponse;
    sync_sandbox_devices_once => sync_sandbox_devices,
        pplx_space_node_mgr_client::proto::SyncSandboxDevicesRequest,
        pplx_space_node_mgr_client::proto::SyncSandboxDevicesResponse;
    get_sandbox_save_rows_once => get_sandbox_save_rows,
        pplx_space_node_mgr_client::proto::GetSandboxSaveRowsRequest,
        pplx_space_node_mgr_client::proto::GetSandboxSaveRowsResponse;
    record_volume_saved_once => record_volume_saved,
        pplx_space_node_mgr_client::proto::RecordVolumeSavedRequest,
        pplx_space_node_mgr_client::proto::RecordVolumeSavedResponse;
    record_volume_save_refused_once => record_volume_save_refused,
        pplx_space_node_mgr_client::proto::RecordVolumeSaveRefusedRequest,
        pplx_space_node_mgr_client::proto::RecordVolumeSaveRefusedResponse;
}

#[cfg(test)]
mod tests;
