use std::time::Duration;

use pplx_space_guest_process::{
    GuestPath, ReadyTimeout, RelativeGuestPath, VolumeMountPathError,
    normalize_volume_mount_subpath, validate_volume_mount_paths,
};
use tonic::Status;

use crate::proto::volumes::{
    self, CheckVolumeMountRequest, MountVolumeRequest, UnmountVolumeRequest, VolumeMountEntry,
};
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

/// Longest volume id a request may carry, in bytes.
pub const MAX_VOLUME_ID_BYTES: usize = 128;

/// Longest attachment id a volume request may carry, in bytes.
pub const MAX_VOLUME_ATTACHMENT_ID_BYTES: usize = 128;

/// Longest path a volume is mounted at, in bytes. The kernel takes a path
/// of this length and no longer one, since it counts the end byte of the
/// path too. A mount at a longer path could not be taken off by its name.
pub const MAX_VOLUME_MOUNT_PATH_BYTES: usize = 4095;

/// Most places one request may mount a volume at.
pub const MAX_VOLUME_MOUNT_ENTRIES: usize = 16;

/// What a call says is in the slot: the volume, the attachment that put it
/// there, and the run of the VM. The guest compares the three and gives them
/// no other meaning.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VolumeClaim {
    volume_id: String,
    vm_run_id: String,
    attachment_id: String,
}

impl VolumeClaim {
    pub fn volume_id(&self) -> &str {
        &self.volume_id
    }

    /// The run of the VM the caller means. It can be empty or malformed: it
    /// is then no run, and equals no run the host names.
    pub fn vm_run_id(&self) -> &str {
        &self.vm_run_id
    }

    pub fn attachment_id(&self) -> &str {
        &self.attachment_id
    }
}

/// The access of one place of a volume. The guest mounts only for writing
/// and refuses a request that has a `Read` place.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum VolumeAccess {
    Read,
    Write,
}

/// One place a volume is mounted at.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VolumeMountPlace {
    path: GuestPath,
    subpath: Option<RelativeGuestPath>,
    access: VolumeAccess,
}

impl VolumeMountPlace {
    /// Canonical absolute path outside every protected path.
    pub fn path(&self) -> &GuestPath {
        &self.path
    }

    /// Canonical directory inside the volume; `None` is the volume's root.
    pub fn subpath(&self) -> Option<&RelativeGuestPath> {
        self.subpath.as_ref()
    }

    pub fn access(&self) -> VolumeAccess {
        self.access
    }
}

/// A mount request that passed every check that needs no guest state.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VolumeMount {
    slot: u32,
    places: Vec<VolumeMountPlace>,
    filesystem: uuid::Uuid,
    claim: VolumeClaim,
    time_left: Option<Duration>,
}

impl VolumeMount {
    pub fn slot(&self) -> u32 {
        self.slot
    }

    /// The places of the request in its order: at least one, and no path
    /// equal to another or inside another.
    pub fn places(&self) -> &[VolumeMountPlace] {
        &self.places
    }

    /// The file system the slot's device must carry.
    pub fn filesystem(&self) -> uuid::Uuid {
        self.filesystem
    }

    /// The volume, attachment and VM run the caller names for the slot.
    pub fn claim(&self) -> &VolumeClaim {
        &self.claim
    }

    /// How long the mount may wait for its turn, never zero. `None` is a
    /// caller that set no limit.
    pub fn time_left(&self) -> Option<Duration> {
        self.time_left
    }
}

/// A mount check that passed every check that needs no guest state.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VolumeMountCheck {
    places: Vec<VolumeMountPlace>,
    time_left: Option<Duration>,
}

impl VolumeMountCheck {
    /// The places of the request, under the rules of a mount request.
    pub fn places(&self) -> &[VolumeMountPlace] {
        &self.places
    }

    /// How long the check may wait for its turn, as that of a mount.
    pub fn time_left(&self) -> Option<Duration> {
        self.time_left
    }
}

/// An unmount request that passed every check that needs no guest state. It
/// names a slot and no path: the guest takes every mount of the slot's device
/// off.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VolumeUnmount {
    slot: u32,
    filesystem: Option<uuid::Uuid>,
    claim: VolumeClaim,
    time_left: Option<Duration>,
}

impl VolumeUnmount {
    pub fn slot(&self) -> u32 {
        self.slot
    }

    /// The UUID of the file system the slot's device has to carry. `None` is
    /// a caller that asks for no compare.
    pub fn filesystem(&self) -> Option<uuid::Uuid> {
        self.filesystem
    }

    /// The volume, attachment and VM run the caller names for the slot.
    pub fn claim(&self) -> &VolumeClaim {
        &self.claim
    }

    /// How long the unmount may wait for its turn, as that of a mount.
    pub fn time_left(&self) -> Option<Duration> {
        self.time_left
    }
}

/// Checks a mount request without touching the guest. A refusal is a
/// [`VolumeFailure`] status.
pub fn validate_mount_volume(request: MountVolumeRequest) -> Result<VolumeMount, Status> {
    let places = validate_volume_mount_entries(&request.entries)?;
    let filesystem = validate_filesystem_uuid(&request.filesystem_uuid)?;
    let claim = validate_volume_claim(request.volume_id, request.vm_run_id, request.attachment_id)?;
    let time_left = validate_time_left(request.time_left)?;
    Ok(VolumeMount {
        slot: request.slot,
        places,
        filesystem,
        claim,
        time_left,
    })
}

/// The file system a mount or an unmount expects on the slot's device.
fn validate_filesystem_uuid(text: &str) -> Result<uuid::Uuid, Status> {
    // The nil UUID names no file system, so it can never be the expected one.
    parse_canonical_uuid(text)
        .filter(|uuid| !uuid.is_nil())
        .ok_or_else(|| {
            VolumeFailure::FilesystemUuidInvalid.status(
                "volume file system UUID must be a lower-case hyphenated UUID other than nil",
            )
        })
}

/// The time a volume call may wait for its turn. The three calls refuse the
/// same times with the same words.
fn validate_time_left(
    time_left: Option<prost_types::Duration>,
) -> Result<Option<Duration>, Status> {
    validate_optional_duration("time_left", time_left).map_err(|_| {
        VolumeFailure::TimeLeftInvalid
            .status("the time left of a volume call must be a duration greater than 0")
    })
}

/// Reads a UUID only in its one wire form, the hyphenated lower-case form,
/// so the same file system has one spelling in every request and record.
fn parse_canonical_uuid(text: &str) -> Option<uuid::Uuid> {
    let uuid = uuid::Uuid::try_parse(text).ok()?;
    let mut buffer = uuid::Uuid::encode_buffer();
    (*uuid.as_hyphenated().encode_lower(&mut buffer) == *text).then_some(uuid)
}

/// Checks a mount-check request without touching the guest. Its entries are
/// refused exactly as those of a mount request.
pub fn validate_check_volume_mount(
    request: CheckVolumeMountRequest,
) -> Result<VolumeMountCheck, Status> {
    Ok(VolumeMountCheck {
        places: validate_volume_mount_entries(&request.entries)?,
        time_left: validate_time_left(request.time_left)?,
    })
}

/// Checks an unmount request without touching the guest. A refusal is a
/// [`VolumeFailure`] status.
pub fn validate_unmount_volume(request: UnmountVolumeRequest) -> Result<VolumeUnmount, Status> {
    let filesystem = request
        .filesystem_uuid
        .as_deref()
        .map(validate_filesystem_uuid)
        .transpose()?;
    Ok(VolumeUnmount {
        slot: request.slot,
        filesystem,
        claim: validate_volume_claim(request.volume_id, request.vm_run_id, request.attachment_id)?,
        time_left: validate_time_left(request.time_left)?,
    })
}

/// The ids are opaque to the guest, so the check of the volume id and of the
/// attachment id only keeps them short and safe to log. The VM run is not
/// checked here: one that is no run is refused as another VM, against the
/// answer of the host.
fn validate_volume_claim(
    volume_id: String,
    vm_run_id: String,
    attachment_id: String,
) -> Result<VolumeClaim, Status> {
    if !is_bounded_visible_ascii(&volume_id, MAX_VOLUME_ID_BYTES) {
        return Err(VolumeFailure::VolumeIdInvalid
            .status("volume id must be 1 to 128 visible ASCII characters"));
    }
    if !is_bounded_visible_ascii(&attachment_id, MAX_VOLUME_ATTACHMENT_ID_BYTES) {
        return Err(VolumeFailure::AttachmentIdInvalid
            .status("volume attachment id must be 1 to 128 visible ASCII characters"));
    }
    Ok(VolumeClaim {
        volume_id,
        vm_run_id,
        attachment_id,
    })
}

fn is_bounded_visible_ascii(id: &str, longest: usize) -> bool {
    !id.is_empty() && id.len() <= longest && id.bytes().all(|byte| byte.is_ascii_graphic())
}

/// The places of one request, in its order. A check and a mount share it, so
/// the two refuse the same entries with the same words.
fn validate_volume_mount_entries(
    entries: &[VolumeMountEntry],
) -> Result<Vec<VolumeMountPlace>, Status> {
    if entries.is_empty() || entries.len() > MAX_VOLUME_MOUNT_ENTRIES {
        return Err(VolumeFailure::EntriesInvalid.status(format!(
            "a volume is mounted at 1 to {MAX_VOLUME_MOUNT_ENTRIES} paths"
        )));
    }
    let mut details = Vec::with_capacity(entries.len());
    for entry in entries {
        let access = match volumes::VolumeAccess::try_from(entry.access) {
            Ok(volumes::VolumeAccess::Read) => VolumeAccess::Read,
            Ok(volumes::VolumeAccess::Write) => VolumeAccess::Write,
            Ok(volumes::VolumeAccess::Unspecified) | Err(_) => {
                return Err(
                    VolumeFailure::AccessInvalid.status("volume access must be read or write")
                );
            }
        };
        details.push((
            validate_volume_mount_subpath(entry.subpath.as_deref())?,
            access,
        ));
    }
    let paths: Vec<&str> = entries.iter().map(|entry| entry.path.as_str()).collect();
    let paths = validate_volume_mount_path_list(&paths)?;
    Ok(paths
        .into_iter()
        .zip(details)
        .map(|(path, (subpath, access))| VolumeMountPlace {
            path,
            subpath,
            access,
        })
        .collect())
}

fn validate_volume_mount_path_list(paths: &[&str]) -> Result<Vec<GuestPath>, Status> {
    let invalid = || {
        VolumeFailure::PathInvalid
            .status("volume mount path must be absolute, bounded, control-free, and traversal-free")
    };
    let paths =
        validate_volume_mount_paths(paths, PROTECTED_VOLUME_MOUNT_PATHS).map_err(|error| {
            match error {
                VolumeMountPathError::Invalid(_) => invalid(),
                VolumeMountPathError::Overlap(..) => VolumeFailure::PathsOverlap
                    .status("no volume mount path may equal another or be inside another"),
                // What is left is the root, a protected path, or a protected list
                // that does not parse: all refuse.
                VolumeMountPathError::Reserved(_) | VolumeMountPathError::InvalidProtected(_) => {
                    VolumeFailure::PathReserved
                        .status("volume mount path is the root or is inside a protected path")
                }
            }
        })?;
    // The bound of a guest path is one byte over what the kernel takes as
    // the name of a mount, so the path is measured here as it will be used.
    let too_long = |path: &GuestPath| path.expose().len() > MAX_VOLUME_MOUNT_PATH_BYTES;
    if paths.iter().any(too_long) {
        return Err(invalid());
    }
    Ok(paths)
}

fn validate_volume_mount_subpath(
    subpath: Option<&str>,
) -> Result<Option<RelativeGuestPath>, Status> {
    subpath
        .map(normalize_volume_mount_subpath)
        .transpose()
        // One text for every refused subpath, so the words carry nothing of
        // the request.
        .map_err(|_| {
            VolumeFailure::SubpathInvalid.status(
                "volume subpath must be relative, bounded, control-free, and traversal-free",
            )
        })
}

#[cfg(test)]
mod tests;
