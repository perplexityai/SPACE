use std::time::Duration;

use pplx_space_guest_process::{
    GuestPath, ReadyTimeout, RelativeGuestPath, VolumeMountPathError,
    normalize_volume_mount_subpath, validate_volume_mount_paths,
};
use tonic::Status;

use crate::proto::operations::write_request::Message as WriteMessage;
use crate::proto::operations::{WriteOpen, WriteOpenWithMode};
use crate::proto::volumes::{self, MountVolumeRequest, UnmountVolumeRequest};
use crate::{VolumeFailure, invalid_argument_status};

/// Validates an optional human-readable `reason` string: rejects empty strings,
/// passes through `None` or non-empty values unchanged.
pub fn validate_optional_reason(reason: Option<String>) -> Result<Option<String>, Status> {
    match reason {
        Some(reason) if reason.is_empty() => Err(Status::invalid_argument(
            "reason must not be empty when provided",
        )),
        reason => Ok(reason),
    }
}

/// Validates an optional positive proto duration for a named field.
/// Rejects negative, malformed, and zero values.
pub fn validate_optional_duration(
    field_name: &str,
    duration: Option<prost_types::Duration>,
) -> Result<Option<Duration>, Status> {
    duration
        .map(|duration| validate_duration_value(field_name, duration))
        .transpose()
}

/// Checks the mode a write asks for. An append keeps its file, mode included.
pub fn validate_file_mode(mode: Option<u32>, append: bool) -> Result<(), Status> {
    match mode {
        None => Ok(()),
        Some(_) if append => Err(Status::invalid_argument(
            "mode cannot be set on an append write",
        )),
        Some(0..=0o777) => Ok(()),
        Some(_) => Err(Status::invalid_argument(
            "mode must be permission bits, 0 to 0777",
        )),
    }
}

/// The first frame of a write. A mode travels in a variant of its own, so a
/// receiver that predates it refuses the write instead of dropping the mode.
pub fn write_opener(open: WriteOpen, mode: Option<u32>) -> WriteMessage {
    match mode {
        None => WriteMessage::Open(open),
        Some(mode) => WriteMessage::OpenWithMode(WriteOpenWithMode {
            open: Some(open),
            mode,
        }),
    }
}

/// The opener a write's first frame carries and the mode it asks for.
pub fn parse_write_opener(
    message: Option<WriteMessage>,
) -> Result<(WriteOpen, Option<u32>), Status> {
    let (open, mode) = match message {
        Some(WriteMessage::Open(open)) => (open, None),
        Some(WriteMessage::OpenWithMode(WriteOpenWithMode {
            open: Some(open),
            mode,
        })) => (open, Some(mode)),
        _ => return Err(Status::invalid_argument("first write message must be open")),
    };
    validate_file_mode(mode, open.append)?;
    Ok((open, mode))
}

/// Validates a required positive proto duration for a named field.
/// Rejects missing, negative, malformed, and zero values.
pub fn validate_duration(
    field_name: &str,
    duration: Option<prost_types::Duration>,
) -> Result<Duration, Status> {
    let duration =
        duration.ok_or_else(|| Status::invalid_argument(format!("{field_name} is required")))?;
    validate_duration_value(field_name, duration)
}

/// Validates a required proto timeout duration, returning it as a
/// [`ReadyTimeout`]. Rejects missing, negative, and zero values.
pub fn validate_timeout(timeout: Option<prost_types::Duration>) -> Result<ReadyTimeout, Status> {
    let timeout = timeout.ok_or_else(|| Status::invalid_argument("timeout is required"))?;
    validate_timeout_value(timeout)
}

/// Validates an optional proto timeout duration, returning it as a
/// [`ReadyTimeout`] when present. Rejects negative and zero values.
pub fn validate_optional_timeout(
    timeout: Option<prost_types::Duration>,
) -> Result<Option<ReadyTimeout>, Status> {
    timeout.map(validate_timeout_value).transpose()
}

fn validate_timeout_value(timeout: prost_types::Duration) -> Result<ReadyTimeout, Status> {
    let duration = validate_duration_value("timeout", timeout)?;
    if std::time::Instant::now().checked_add(duration).is_none() {
        return Err(Status::invalid_argument(
            "timeout is too large for the runtime clock",
        ));
    }
    ReadyTimeout::new(duration).map_err(invalid_argument_status)
}

fn validate_duration_value(
    field_name: &str,
    duration: prost_types::Duration,
) -> Result<Duration, Status> {
    if duration.seconds < 0 || duration.nanos < 0 || duration.nanos >= 1_000_000_000 {
        return Err(Status::invalid_argument(format!(
            "{field_name} must be a valid positive duration"
        )));
    }
    let duration = Duration::new(
        duration.seconds.cast_unsigned(),
        duration.nanos.cast_unsigned(),
    );
    if duration.is_zero() {
        return Err(Status::invalid_argument(format!(
            "{field_name} must be greater than 0"
        )));
    }
    Ok(duration)
}

/// Guest paths a volume is never mounted at, inside, or over: the system
/// trees and the kernel and runtime file systems. The root is always refused.
pub const PROTECTED_VOLUME_MOUNT_PATHS: &[&str] = &[
    "/bin", "/boot", "/dev", "/etc", "/lib", "/lib64", "/proc", "/run", "/sbin", "/sys", "/usr",
];

/// How the guest mounts a volume. `Read` is a read-only mount.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum VolumeAccess {
    Read,
    Write,
}

/// A mount request that passed every check that needs no guest state.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VolumeMount {
    slot: u32,
    path: GuestPath,
    access: VolumeAccess,
    subpath: Option<RelativeGuestPath>,
    filesystem: uuid::Uuid,
}

impl VolumeMount {
    pub fn slot(&self) -> u32 {
        self.slot
    }

    /// Canonical absolute path outside every protected path.
    pub fn path(&self) -> &GuestPath {
        &self.path
    }

    pub fn access(&self) -> VolumeAccess {
        self.access
    }

    /// Canonical directory inside the volume; `None` is the volume's root.
    pub fn subpath(&self) -> Option<&RelativeGuestPath> {
        self.subpath.as_ref()
    }

    /// The file system the slot's device must carry.
    pub fn filesystem(&self) -> uuid::Uuid {
        self.filesystem
    }
}

/// An unmount request that passed every check that needs no guest state.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VolumeUnmount {
    slot: u32,
    path: GuestPath,
}

impl VolumeUnmount {
    pub fn slot(&self) -> u32 {
        self.slot
    }

    pub fn path(&self) -> &GuestPath {
        &self.path
    }
}

/// Checks a mount request without touching the guest. A refusal is a
/// [`VolumeFailure`] status.
pub fn validate_mount_volume(request: MountVolumeRequest) -> Result<VolumeMount, Status> {
    let access = match volumes::VolumeAccess::try_from(request.access) {
        Ok(volumes::VolumeAccess::Read) => VolumeAccess::Read,
        Ok(volumes::VolumeAccess::Write) => VolumeAccess::Write,
        Ok(volumes::VolumeAccess::Unspecified) | Err(_) => {
            return Err(VolumeFailure::AccessInvalid.status("volume access must be read or write"));
        }
    };
    let path = validate_volume_mount_path(&request.path)?;
    let subpath = request
        .subpath
        .as_deref()
        .map(normalize_volume_mount_subpath)
        .transpose()
        .map_err(|error| VolumeFailure::SubpathInvalid.status(error.to_string()))?;
    // The nil UUID names no file system, so it can never be the expected one.
    let filesystem = uuid::Uuid::try_parse(&request.filesystem_uuid)
        .ok()
        .filter(|uuid| !uuid.is_nil())
        .ok_or_else(|| {
            VolumeFailure::FilesystemUuidInvalid
                .status("volume file system UUID must be a UUID other than nil")
        })?;
    Ok(VolumeMount {
        slot: request.slot,
        path,
        access,
        subpath,
        filesystem,
    })
}

/// Checks an unmount request without touching the guest. A refusal is a
/// [`VolumeFailure`] status.
pub fn validate_unmount_volume(request: UnmountVolumeRequest) -> Result<VolumeUnmount, Status> {
    Ok(VolumeUnmount {
        slot: request.slot,
        path: validate_volume_mount_path(&request.path)?,
    })
}

fn validate_volume_mount_path(path: &str) -> Result<GuestPath, Status> {
    match validate_volume_mount_paths(&[path], PROTECTED_VOLUME_MOUNT_PATHS).as_deref() {
        Ok([path]) => Ok(path.clone()),
        Err(VolumeMountPathError::Invalid(_)) => Err(VolumeFailure::PathInvalid.status(
            "volume mount path must be absolute, bounded, control-free, and traversal-free",
        )),
        // One path cannot overlap another, so what is left is the root, a
        // protected path, or a protected list that does not parse: all refuse.
        Ok(_) | Err(_) => Err(VolumeFailure::PathReserved
            .status("volume mount path is the root or is inside a protected path")),
    }
}

#[cfg(test)]
mod tests;
