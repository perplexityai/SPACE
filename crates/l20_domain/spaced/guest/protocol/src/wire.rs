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
    status::{CONFINEMENT_UNAVAILABLE, ERROR_REASON_METADATA_KEY, INSTANCE_MISMATCH},
};
use pplx_space_pii::Pii;
use tonic::{Code, Status, metadata::MetadataValue};

use crate::invalid_argument_status;
use crate::proto::operations::ConfinementNetwork;

/// Refuse a request meant for another instance of the guest agent. Handlers
/// call it before any effect or retry lookup.
pub fn require_instance(expected: Option<&str>, instance_id: &str) -> Result<(), Status> {
    if expected.is_none_or(|expected| expected == instance_id) {
        return Ok(());
    }
    let mut status = Status::failed_precondition("the guest agent restarted; nothing was run");
    status.metadata_mut().insert(
        ERROR_REASON_METADATA_KEY,
        MetadataValue::from_static(INSTANCE_MISMATCH),
    );
    Err(status)
}

/// Refuse a start that asks to be confined: no guest can confine one command
/// yet, and running it unconfined would break the caller's assumption.
/// Handlers call it before any effect.
pub fn require_no_confinement(
    requested: Option<&crate::proto::operations::ConfinementRequest>,
) -> Result<(), Status> {
    let Some(requested) = requested else {
        return Ok(());
    };
    if requested
        .network
        .is_some_and(|_| requested.network() == ConfinementNetwork::Unspecified)
    {
        return Err(Status::invalid_argument(
            "confinement network must be a known value",
        ));
    }
    if requested.folders.is_empty() && requested.network.is_none() {
        return Ok(());
    }
    if requested.unconfined {
        return Err(Status::invalid_argument(
            "an unconfined start cannot also restrict folders or network",
        ));
    }
    let mut status =
        Status::failed_precondition("this guest cannot confine a command; nothing was run");
    status.metadata_mut().insert(
        ERROR_REASON_METADATA_KEY,
        MetadataValue::from_static(CONFINEMENT_UNAVAILABLE),
    );
    Err(status)
}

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
    /// The request names no access, or one this guest does not know.
    AccessInvalid,
    /// The mount path is not an absolute, bounded path free of `..`.
    PathInvalid,
    /// The mount path is the root, a protected path, or inside one.
    PathReserved,
    /// The subpath is not a relative, bounded path free of `..`.
    SubpathInvalid,
    /// The file-system UUID is missing, malformed or nil.
    FilesystemUuidInvalid,
    /// The mount path, or a part of it, exists and is not a directory.
    PathNotDirectory,
    /// The mount path is a directory that has entries.
    PathNotEmpty,
    /// Something else is already mounted at the mount path.
    PathIsMountPoint,
    /// The slot has no block device in this guest.
    DeviceNotFound,
    /// The slot's device does not carry the file system the request names.
    FilesystemMismatch,
    /// The mount itself failed; nothing is left mounted.
    MountFailed,
    /// The slot's device is not mounted at the path.
    NotMounted,
    /// The mount is in use; it stays mounted.
    UnmountBusy,
    /// The unmount failed for another reason; the mount may remain.
    UnmountFailed,
}

impl VolumeFailure {
    pub const ALL: [Self; 14] = [
        Self::AccessInvalid,
        Self::PathInvalid,
        Self::PathReserved,
        Self::SubpathInvalid,
        Self::FilesystemUuidInvalid,
        Self::PathNotDirectory,
        Self::PathNotEmpty,
        Self::PathIsMountPoint,
        Self::DeviceNotFound,
        Self::FilesystemMismatch,
        Self::MountFailed,
        Self::NotMounted,
        Self::UnmountBusy,
        Self::UnmountFailed,
    ];

    /// The stable reason on the wire.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::AccessInvalid => "volume-access-invalid",
            Self::PathInvalid => "volume-path-invalid",
            Self::PathReserved => "volume-path-reserved",
            Self::SubpathInvalid => "volume-subpath-invalid",
            Self::FilesystemUuidInvalid => "volume-filesystem-uuid-invalid",
            Self::PathNotDirectory => "volume-path-not-directory",
            Self::PathNotEmpty => "volume-path-not-empty",
            Self::PathIsMountPoint => "volume-path-is-mount-point",
            Self::DeviceNotFound => "volume-device-not-found",
            Self::FilesystemMismatch => "volume-filesystem-mismatch",
            Self::MountFailed => "volume-mount-failed",
            Self::NotMounted => "volume-not-mounted",
            Self::UnmountBusy => "volume-unmount-busy",
            Self::UnmountFailed => "volume-unmount-failed",
        }
    }

    /// A malformed request is INVALID_ARGUMENT, a guest state that refuses the
    /// request is FAILED_PRECONDITION, and a failed system call is INTERNAL.
    pub fn code(self) -> Code {
        match self {
            Self::AccessInvalid
            | Self::PathInvalid
            | Self::PathReserved
            | Self::SubpathInvalid
            | Self::FilesystemUuidInvalid => Code::InvalidArgument,
            Self::PathNotDirectory
            | Self::PathNotEmpty
            | Self::PathIsMountPoint
            | Self::DeviceNotFound
            | Self::FilesystemMismatch
            | Self::NotMounted
            | Self::UnmountBusy => Code::FailedPrecondition,
            Self::MountFailed | Self::UnmountFailed => Code::Internal,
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

#[cfg(test)]
mod tests;
