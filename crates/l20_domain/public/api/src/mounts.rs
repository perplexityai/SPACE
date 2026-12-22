//! Admission of the volume mounts of one sandbox.
//!
//! [`admit_volume_mounts`] takes the whole mount list a sandbox would have and
//! returns it in canonical form, or the first reason to refuse it. It is pure:
//! it looks up no volume and reads no policy of its own. The caller passes the
//! protected paths.

use std::fmt;
use std::str::FromStr;

use pplx_space_guest_process::{
    GuestPath, RelativeGuestPath, VolumeMountPathError, normalize_volume_mount_subpath,
    validate_volume_mount_paths,
};

use crate::PublicVolumeId;

/// The `reason` detail of a refused mount. [`MountRejectReason::as_str`] gives
/// the wire string a client matches on.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum MountRejectReason {
    /// `volume_path_invalid`: a mount path that is not a clean absolute path.
    PathInvalid,
    /// `volume_path_overlap`: a mount path that equals, contains or sits under
    /// another mount path of the same sandbox.
    PathOverlap,
    /// `volume_path_reserved`: a mount path that equals, contains or sits
    /// under a protected path.
    PathReserved,
    /// `volume_subpath_invalid`: a subpath that is not a clean relative path.
    SubpathInvalid,
}

impl MountRejectReason {
    const ALL: [Self; 4] = [
        Self::PathInvalid,
        Self::PathOverlap,
        Self::PathReserved,
        Self::SubpathInvalid,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PathInvalid => "volume_path_invalid",
            Self::PathOverlap => "volume_path_overlap",
            Self::PathReserved => "volume_path_reserved",
            Self::SubpathInvalid => "volume_subpath_invalid",
        }
    }
}

impl fmt::Display for MountRejectReason {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// A string that is not one of the [`MountRejectReason`] wire strings.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("unknown mount reject reason")]
pub struct UnknownMountRejectReason;

impl FromStr for MountRejectReason {
    type Err = UnknownMountRejectReason;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::ALL
            .into_iter()
            .find(|reason| reason.as_str() == value)
            .ok_or(UnknownMountRejectReason)
    }
}

/// How a sandbox may use a mounted volume. Admission accepts only
/// [`MountAccess::Write`] for now.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MountAccess {
    Read,
    Write,
}

/// One entry of a sandbox's mount list, as the caller gave it. Its `Debug`
/// shows `path` and `subpath` as `<redacted>`, because they are caller text.
#[derive(Clone, Copy)]
pub struct RequestedMount<'a> {
    pub volume_id: PublicVolumeId,
    pub path: &'a str,
    /// A directory inside the volume; `None` mounts the volume root.
    pub subpath: Option<&'a str>,
    pub access: MountAccess,
}

impl fmt::Debug for RequestedMount<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let redacted = format_args!("<redacted>");
        formatter
            .debug_struct("RequestedMount")
            .field("volume_id", &self.volume_id)
            .field("path", &redacted)
            .field("subpath", &self.subpath.map(|_| redacted))
            .field("access", &self.access)
            .finish()
    }
}

/// One admitted mount, with `path` and `subpath` in canonical form.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AdmittedMount {
    pub volume_id: PublicVolumeId,
    pub path: GuestPath,
    pub subpath: Option<RelativeGuestPath>,
    pub access: MountAccess,
}

/// What a deployment forbids as a mount path. Data only: this crate has no
/// default list.
#[derive(Clone, Copy, Debug)]
pub struct MountAdmissionPolicy<'a> {
    /// Absolute guest paths. A mount path may not equal one, sit under one, or
    /// contain one.
    pub protected_paths: &'a [&'a str],
}

/// Why a mount list was refused. It names entries by zero-based index and never
/// carries the path or subpath text.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum MountAdmissionError {
    #[error("mounts[{index}].access must be write")]
    AccessUnsupported { index: usize },
    #[error("mounts[{index}].subpath is not a valid relative path")]
    SubpathInvalid { index: usize },
    #[error("mounts[{index}].path is not a valid absolute path")]
    PathInvalid { index: usize },
    #[error("mounts[{index}].path is protected")]
    PathReserved { index: usize },
    /// `index` is the later of the two entries.
    #[error("mounts[{index}].path overlaps mounts[{other}].path")]
    PathOverlap { index: usize, other: usize },
    /// The policy is wrong, not the request: a server error.
    #[error("protected path {index} of the mount policy is invalid")]
    InvalidPolicy { index: usize },
}

impl MountAdmissionError {
    /// The `reason` detail for the caller, where the rejection has one.
    pub const fn reason(&self) -> Option<MountRejectReason> {
        match self {
            Self::PathInvalid { .. } => Some(MountRejectReason::PathInvalid),
            Self::PathReserved { .. } => Some(MountRejectReason::PathReserved),
            Self::PathOverlap { .. } => Some(MountRejectReason::PathOverlap),
            Self::SubpathInvalid { .. } => Some(MountRejectReason::SubpathInvalid),
            Self::AccessUnsupported { .. } | Self::InvalidPolicy { .. } => None,
        }
    }

    /// The request field at fault, named as in the request body. `None` when
    /// the request is not at fault.
    pub fn field(&self) -> Option<String> {
        match *self {
            Self::AccessUnsupported { index } => Some(format!("mounts[{index}].access")),
            Self::SubpathInvalid { index } => Some(format!("mounts[{index}].subpath")),
            Self::PathInvalid { index }
            | Self::PathReserved { index }
            | Self::PathOverlap { index, .. } => Some(format!("mounts[{index}].path")),
            Self::InvalidPolicy { .. } => None,
        }
    }
}

/// Checks the mount list of one sandbox and returns it in the same order.
///
/// Access and subpath are checked entry by entry, first entry first. Then all
/// paths are checked together by [`validate_volume_mount_paths`], which gives
/// the rules for a path. Subpaths are not compared with each other, so one
/// volume may be mounted at two paths.
pub fn admit_volume_mounts(
    requested: &[RequestedMount<'_>],
    policy: &MountAdmissionPolicy<'_>,
) -> Result<Vec<AdmittedMount>, MountAdmissionError> {
    use MountAdmissionError as Error;

    let mut subpaths = Vec::with_capacity(requested.len());
    for (index, mount) in requested.iter().enumerate() {
        if mount.access != MountAccess::Write {
            return Err(Error::AccessUnsupported { index });
        }
        let subpath = mount.subpath.map(normalize_volume_mount_subpath);
        subpaths.push(
            subpath
                .transpose()
                .map_err(|_| Error::SubpathInvalid { index })?,
        );
    }

    let destinations: Vec<_> = requested.iter().map(|mount| mount.path).collect();
    let paths =
        validate_volume_mount_paths(&destinations, policy.protected_paths).map_err(|error| {
            match error {
                VolumeMountPathError::Invalid(index) => Error::PathInvalid { index },
                VolumeMountPathError::InvalidProtected(index) => Error::InvalidPolicy { index },
                VolumeMountPathError::Reserved(index) => Error::PathReserved { index },
                VolumeMountPathError::Overlap(one, two) => Error::PathOverlap {
                    index: one.max(two),
                    other: one.min(two),
                },
            }
        })?;

    Ok(requested
        .iter()
        .zip(paths)
        .zip(subpaths)
        .map(|((mount, path), subpath)| AdmittedMount {
            volume_id: mount.volume_id,
            path,
            subpath,
            access: mount.access,
        })
        .collect())
}

#[cfg(test)]
mod tests;
