//! Shared conversions between generated protobuf structs and guest-process
//! domain types.
//!
//! Keep service methods focused on transport behavior by putting repeated
//! parse/serialize glue here.
//!
//! PII boundary anchor: when a protobuf boundary must expose a value that is
//! normally redacted, keep the `Pii::new(...).expose_pii()` pattern visible so
//! future observability work can grep for intentional PII sinks.

use std::collections::HashMap;

use pplx_space_guest_process::{
    EnvMap, EnvSanitizationIssue, IdempotencyKey, ReadyTimeout, RelativeGlobPattern,
    status::ERROR_REASON_METADATA_KEY,
};
use pplx_space_pii::Pii;
use prost::Message as _;
use tonic::{Code, Status, metadata::MetadataValue};

use crate::invalid_argument_status;
use crate::proto::{bridge_guest::FlushFilesystemsResponse, volumes::VolumeFlushReport};

/// Encode a duration without wrapping seconds that exceed the wire range.
pub fn duration_to_proto(duration: std::time::Duration) -> Result<prost_types::Duration, Status> {
    duration.try_into().map_err(invalid_argument_status)
}

/// Encode a wall-clock instant. Spaced rejects pre-epoch clocks rather than
/// silently publishing a fabricated timestamp; optional metadata may omit it.
pub fn system_time_to_proto(time: std::time::SystemTime) -> Result<prost_types::Timestamp, Status> {
    let duration = time
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|error| Status::internal(format!("clock before unix epoch: {error}")))?;
    Ok(prost_types::Timestamp {
        seconds: i64::try_from(duration.as_secs())
            .map_err(|_| Status::internal("clock exceeds timestamp range"))?,
        nanos: duration.subsec_nanos() as i32,
    })
}

pub fn proto_duration(timeout: ReadyTimeout) -> prost_types::Duration {
    let timeout = timeout.as_duration();
    prost_types::Duration {
        seconds: timeout.as_secs() as i64,
        nanos: timeout.subsec_nanos() as i32,
    }
}

pub fn proto_idempotency_key(key: Option<IdempotencyKey>) -> Option<String> {
    key.map(|key| key.as_str().to_string())
}

pub fn proto_env(env: &EnvMap) -> HashMap<String, String> {
    env.as_map()
        .iter()
        .map(|(key, value)| {
            (
                key.as_str().to_string(),
                Pii::new(value).expose_pii().expose().to_string(),
            )
        })
        .collect()
}

pub fn parse_env(env: HashMap<String, String>) -> EnvMap {
    let (env, issues) = EnvMap::sanitize(env);
    warn_env_sanitization_issues("spaced_env", &issues);
    env
}

fn warn_env_sanitization_issues(context: &'static str, issues: &[EnvSanitizationIssue]) {
    if issues.is_empty() {
        return;
    }
    tracing::warn!(
        context = context,
        env_issue_count = issues.len(),
        env_issues = ?issues,
        "dropped invalid env entries"
    );
}

pub fn parse_globs(values: Vec<String>) -> Result<Vec<RelativeGlobPattern>, Status> {
    values
        .into_iter()
        .map(|value| RelativeGlobPattern::parse(value.trim().to_string()))
        .collect::<Result<Vec<_>, _>>()
        .map_err(invalid_argument_status)
}

pub fn proto_globs(values: &[RelativeGlobPattern]) -> Vec<String> {
    values
        .iter()
        .map(|value| value.as_str().to_string())
        .collect()
}

impl crate::proto::operations::ProcessExit {
    /// The shell-style exit code a process exit is reported with, in the
    /// stream's `process_exited` and in the process API alike: the process's
    /// own code, 128 plus the signal for a signaled exit, 124 for a timeout,
    /// and 1 when the outcome is unknown.
    pub fn shell_exit_code(&self) -> i32 {
        use crate::proto::operations::process_exit::Outcome;
        match &self.outcome {
            Some(Outcome::Exited(exited)) => exited.exit_code,
            // The signal comes from the guest: saturate rather than overflow.
            Some(Outcome::Signaled(signaled)) => {
                128_i32.saturating_add(signaled.signal.unwrap_or_default())
            }
            Some(Outcome::TimedOut(_)) => 124,
            Some(Outcome::Unknown(_)) | None => 1,
        }
    }
}

/// Why the guest refused or failed a volume mount or unmount.
///
/// The reason is the [`ERROR_REASON_METADATA_KEY`] value of the status, which
/// hops relay unchanged. Each reason has one gRPC code, so a status that
/// carries the reason under another code is not read as that reason.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum VolumeFailure {
    /// The request names no place to mount at, or more than the most one
    /// request may name.
    EntriesInvalid,
    /// The entries are well formed, and this guest cannot mount them: it
    /// mounts a volume only for writing.
    EntriesUnsupported,
    /// An entry names no access, or one this guest does not know.
    AccessInvalid,
    /// The mount path is not an absolute, bounded path free of `..`.
    PathInvalid,
    /// The mount path is the root, a protected path, or inside one.
    PathReserved,
    /// A mount path of the request equals another of its paths, or is inside
    /// one. Or it is above or below a path that shows another volume.
    PathsOverlap,
    /// The subpath is not a relative, bounded path free of `..`.
    SubpathInvalid,
    /// The file-system UUID is missing, malformed or nil.
    FilesystemUuidInvalid,
    /// The volume id is missing, too long, or not visible ASCII.
    VolumeIdInvalid,
    /// The attachment id is missing, too long, or not visible ASCII.
    AttachmentIdInvalid,
    /// The time a call may wait for its turn is zero, negative or no
    /// duration.
    TimeLeftInvalid,
    /// The host did not say what is in the slot. Nothing changed in the
    /// guest; the same call may be sent again.
    SlotUnconfirmed,
    /// The call names another VM than the one the host runs, or none. Nothing
    /// changed in the guest.
    WrongVm,
    /// The host holds another volume or another attachment in the slot than
    /// the call names, or nothing. Nothing changed in the guest.
    SlotMismatch,
    /// The host holds the volume and the attachment of the call in the slot
    /// and says that the volume is leaving, so the guest does not mount it.
    /// Or the guest itself answered "done" to an unmount of that volume and
    /// attachment, and a mount after it needs a new attachment id. Nothing
    /// changed in the guest.
    SlotLeaving,
    /// This guest had to undo a mount of the attachment the call names. A
    /// mount needs a new attachment id. Nothing changed in the guest.
    AttachmentEnded,
    /// The mount path, or a part of it, exists and is not a directory.
    PathNotDirectory,
    /// The mount path is a directory that has entries.
    PathNotEmpty,
    /// Something else is already mounted at the mount path.
    PathIsMountPoint,
    /// The volume is mounted in the guest already, and a path of the request
    /// does not show it. Nothing changed in the guest.
    PathsMismatch,
    /// The subpath, or a part of it, is in the volume and is not a directory.
    SubpathNotDirectory,
    /// The guest has no account for its default user, so it cannot name the
    /// owner of a new volume.
    DefaultUserNotFound,
    /// The slot has no block device in this guest.
    DeviceNotFound,
    /// The slot's device does not carry the file system the request names.
    FilesystemMismatch,
    /// The time the caller gave a call ended before the call had its turn:
    /// it waited for the call in progress of its slot, for the host's answer
    /// or for the call that changed the guest. This call read nothing of the
    /// guest and changed nothing in it: it mounted nothing and took nothing
    /// off.
    DeadlineExceeded,
    /// The mount itself failed. What is left in the guest is in
    /// [`VolumeMountAftermath`].
    MountFailed,
    /// A mount of the slot's device, or the device itself, is in use. The
    /// volume stays in the guest; a mount of it may be gone.
    UnmountBusy,
    /// The unmount failed for another reason, or the guest could not tell
    /// whether the device is free. A mount of the device may remain.
    UnmountFailed,
    /// A disk that left the bus is still mounted, and the guest cannot tell
    /// whether that mount shows the volume of the unmount. Whether the
    /// volume is unmounted is not known; the unmount is not noted as done.
    UnmountUnknown,
    /// Every mount of the volume is off, and the guest's last sync of it did
    /// not pass: its last writes may not be on the disk. A repeat of the
    /// unmount answers the same.
    UnmountUnsaved,
}

impl VolumeFailure {
    pub const ALL: [Self; 30] = [
        Self::EntriesInvalid,
        Self::EntriesUnsupported,
        Self::AccessInvalid,
        Self::PathInvalid,
        Self::PathReserved,
        Self::PathsOverlap,
        Self::SubpathInvalid,
        Self::FilesystemUuidInvalid,
        Self::VolumeIdInvalid,
        Self::AttachmentIdInvalid,
        Self::TimeLeftInvalid,
        Self::SlotUnconfirmed,
        Self::WrongVm,
        Self::SlotMismatch,
        Self::SlotLeaving,
        Self::AttachmentEnded,
        Self::PathNotDirectory,
        Self::PathNotEmpty,
        Self::PathIsMountPoint,
        Self::PathsMismatch,
        Self::SubpathNotDirectory,
        Self::DefaultUserNotFound,
        Self::DeviceNotFound,
        Self::FilesystemMismatch,
        Self::DeadlineExceeded,
        Self::MountFailed,
        Self::UnmountBusy,
        Self::UnmountFailed,
        Self::UnmountUnknown,
        Self::UnmountUnsaved,
    ];

    /// The stable reason on the wire.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::EntriesInvalid => "volume-entries-invalid",
            Self::EntriesUnsupported => "volume-entries-unsupported",
            Self::AccessInvalid => "volume-access-invalid",
            Self::PathInvalid => "volume-path-invalid",
            Self::PathReserved => "volume-path-reserved",
            Self::PathsOverlap => "volume-paths-overlap",
            Self::SubpathInvalid => "volume-subpath-invalid",
            Self::FilesystemUuidInvalid => "volume-filesystem-uuid-invalid",
            Self::VolumeIdInvalid => "volume-id-invalid",
            Self::AttachmentIdInvalid => "volume-attachment-id-invalid",
            Self::TimeLeftInvalid => "volume-time-left-invalid",
            Self::SlotUnconfirmed => "volume-slot-unconfirmed",
            Self::WrongVm => "volume-wrong-vm",
            Self::SlotMismatch => "volume-slot-mismatch",
            Self::SlotLeaving => "volume-slot-leaving",
            Self::AttachmentEnded => "volume-attachment-ended",
            Self::PathNotDirectory => "volume-path-not-directory",
            Self::PathNotEmpty => "volume-path-not-empty",
            Self::PathIsMountPoint => "volume-path-is-mount-point",
            Self::PathsMismatch => "volume-paths-mismatch",
            Self::SubpathNotDirectory => "volume-subpath-not-directory",
            Self::DefaultUserNotFound => "volume-default-user-not-found",
            Self::DeviceNotFound => "volume-device-not-found",
            Self::FilesystemMismatch => "volume-filesystem-mismatch",
            Self::DeadlineExceeded => "volume-deadline-exceeded",
            Self::MountFailed => "volume-mount-failed",
            Self::UnmountBusy => "volume-unmount-busy",
            Self::UnmountFailed => "volume-unmount-failed",
            Self::UnmountUnknown => "volume-unmount-unknown",
            Self::UnmountUnsaved => "volume-unmount-unsaved",
        }
    }

    /// A request this guest cannot take is INVALID_ARGUMENT, a guest state that
    /// refuses the request is FAILED_PRECONDITION, and a failed system call is
    /// INTERNAL. A call the host did not confirm is ABORTED: it is the one
    /// answer that asks for the same call again. A mount whose time ended
    /// before its turn is DEADLINE_EXCEEDED. An unmount the guest cannot
    /// judge is UNKNOWN, and one that may have lost writes is DATA_LOSS.
    pub fn code(self) -> Code {
        match self {
            Self::EntriesInvalid
            | Self::EntriesUnsupported
            | Self::AccessInvalid
            | Self::PathInvalid
            | Self::PathReserved
            | Self::PathsOverlap
            | Self::SubpathInvalid
            | Self::FilesystemUuidInvalid
            | Self::VolumeIdInvalid
            | Self::AttachmentIdInvalid
            | Self::TimeLeftInvalid => Code::InvalidArgument,
            Self::SlotUnconfirmed => Code::Aborted,
            Self::WrongVm
            | Self::SlotMismatch
            | Self::SlotLeaving
            | Self::AttachmentEnded
            | Self::PathNotDirectory
            | Self::PathNotEmpty
            | Self::PathIsMountPoint
            | Self::PathsMismatch
            | Self::SubpathNotDirectory
            | Self::DefaultUserNotFound
            | Self::DeviceNotFound
            | Self::FilesystemMismatch
            | Self::UnmountBusy => Code::FailedPrecondition,
            Self::DeadlineExceeded => Code::DeadlineExceeded,
            Self::MountFailed | Self::UnmountFailed => Code::Internal,
            Self::UnmountUnknown => Code::Unknown,
            Self::UnmountUnsaved => Code::DataLoss,
        }
    }

    /// The status the guest answers with. `message` is for people and must
    /// not contain a guest path.
    pub fn status(self, message: impl Into<String>) -> Status {
        let mut status = Status::new(self.code(), message);
        status.metadata_mut().insert(
            ERROR_REASON_METADATA_KEY,
            MetadataValue::from_static(self.as_str()),
        );
        status
    }

    pub fn from_status(status: &Status) -> Option<Self> {
        let reason = status
            .metadata()
            .get(ERROR_REASON_METADATA_KEY)?
            .to_str()
            .ok()?;
        Self::ALL
            .into_iter()
            .find(|failure| failure.as_str() == reason && failure.code() == status.code())
    }
}

/// Metadata key of a failed mount's answer to "was a path of the request
/// bound?". Its value is `true` or `false`.
pub const VOLUME_PATH_BOUND_METADATA_KEY: &str = "space-volume-path-bound";

/// Metadata key of a failed mount's answer to "did the guest take back all it
/// mounted?". Its value is `true` or `false`.
pub const VOLUME_UNDO_COMPLETE_METADATA_KEY: &str = "space-volume-undo-complete";

/// What a failed mount says it left in the guest. The two facts travel beside
/// the reason, as metadata of the status.
///
/// `None` is "not known": the status does not carry the fact, or carries
/// another word than `true` or `false`. It is never read as `false`, so a
/// reader cannot take a silent guest for one that bound no path.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct VolumeMountAftermath {
    /// Whether the guest made a path of the request a way to the disk.
    pub path_bound: Option<bool>,
    /// Whether no mount of the disk is left in the guest.
    pub undo_complete: Option<bool>,
}

impl VolumeMountAftermath {
    /// Writes each known fact on the status. A fact that is not known leaves
    /// the status as it is.
    pub fn write_to(self, status: &mut Status) {
        for (key, fact) in [
            (VOLUME_PATH_BOUND_METADATA_KEY, self.path_bound),
            (VOLUME_UNDO_COMPLETE_METADATA_KEY, self.undo_complete),
        ] {
            if let Some(fact) = fact {
                let word = if fact { "true" } else { "false" };
                status
                    .metadata_mut()
                    .insert(key, MetadataValue::from_static(word));
            }
        }
    }

    pub fn from_status(status: &Status) -> Self {
        let fact = |key| match status.metadata().get(key)?.to_str().ok()? {
            "true" => Some(true),
            "false" => Some(false),
            _ => None,
        };
        Self {
            path_bound: fact(VOLUME_PATH_BOUND_METADATA_KEY),
            undo_complete: fact(VOLUME_UNDO_COMPLETE_METADATA_KEY),
        }
    }
}

/// Reason of a failed flush that has no word of the root's writes.
pub const FLUSH_ROOT_NOT_KNOWN_REASON: &str = "guest-flush-root-not-known";

/// What a failed flush of the guest still says. It travels on the status, so a
/// reader that does not know it has a failed flush and counts nothing as saved.
#[derive(Clone, Debug, PartialEq)]
pub struct FailedFlush {
    /// Whether the sync of the root had not ended. Otherwise it failed, or the
    /// guest did not say.
    pub root_not_known: bool,
    /// The volumes, each with its own state. Its `unmounted_paths` are left
    /// out: a status is logged, and a guest path must not be. `None` when the
    /// guest sent none.
    pub volumes: Option<VolumeFlushReport>,
}

impl FailedFlush {
    /// The same status with the facts on it.
    pub fn on(self, status: &Status) -> Status {
        let mut volumes = self.volumes;
        for row in volumes.iter_mut().flat_map(|report| &mut report.volumes) {
            row.unmounted_paths.clear();
        }
        // The whole answer, as a report with no volume has no bytes of its own.
        let details = FlushFilesystemsResponse { volumes }.encode_to_vec();
        let mut metadata = status.metadata().clone();
        if self.root_not_known {
            metadata.insert(
                ERROR_REASON_METADATA_KEY,
                MetadataValue::from_static(FLUSH_ROOT_NOT_KNOWN_REASON),
            );
        }
        Status::with_details_and_metadata(status.code(), status.message(), details.into(), metadata)
    }

    pub fn from_status(status: &Status) -> Self {
        let reason = status.metadata().get(ERROR_REASON_METADATA_KEY);
        Self {
            root_not_known: reason.is_some_and(|reason| reason == FLUSH_ROOT_NOT_KNOWN_REASON),
            volumes: FlushFilesystemsResponse::decode(status.details())
                .ok()
                .and_then(|answer| answer.volumes),
        }
    }
}

#[cfg(test)]
mod tests;
