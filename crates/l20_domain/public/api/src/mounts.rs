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

/// One admitted mount, with its path and subpath in canonical form.
///
/// It is an entry of an [`AdmittedMounts`]. Its fields are private and read
/// through the getters, so code outside this module can neither build an entry
/// nor change one. An entry can be cloned out of its collection, and alone it
/// does not say which other entries it was admitted with; only the collection
/// does.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AdmittedMount {
    volume_id: PublicVolumeId,
    path: GuestPath,
    subpath: Option<RelativeGuestPath>,
    access: MountAccess,
}

impl AdmittedMount {
    pub fn volume_id(&self) -> PublicVolumeId {
        self.volume_id
    }

    /// The mount path, in canonical form.
    pub fn path(&self) -> &GuestPath {
        &self.path
    }

    /// The directory inside the volume, in canonical form; `None` mounts the
    /// volume root.
    pub fn subpath(&self) -> Option<&RelativeGuestPath> {
        self.subpath.as_ref()
    }

    pub fn access(&self) -> MountAccess {
        self.access
    }
}

/// The entries of one mount list that [`admit_volume_mounts`] admitted
/// together in one call, under the policy given to that call.
///
/// A value comes from that function, or is a clone of one that did: the field
/// is private, and there is no public constructor or conversion. Access is
/// read-only: no public item adds, removes or changes an entry, or joins two
/// collections. The policy is not kept, so a value does not say which policy
/// its call was given.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AdmittedMounts {
    entries: Vec<AdmittedMount>,
}

impl AdmittedMounts {
    /// The entries, in the order of the requested list.
    pub fn iter(&self) -> std::slice::Iter<'_, AdmittedMount> {
        self.entries.iter()
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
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
) -> Result<AdmittedMounts, MountAdmissionError> {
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

    let entries = requested
        .iter()
        .zip(paths)
        .zip(subpaths)
        .map(|((mount, path), subpath)| AdmittedMount {
            volume_id: mount.volume_id,
            path,
            subpath,
            access: mount.access,
        })
        .collect();
    Ok(AdmittedMounts { entries })
}

/// What code outside this module cannot do with an admitted result, as doc
/// tests: they compile as a caller of the crate does. Each `compile_fail`
/// example ends with the line that must not compile; the example after it is
/// the same text without that line, and it compiles and runs.
#[cfg(doctest)]
mod outside_callers {
    /// An entry cannot be built from its fields.
    ///
    /// ```compile_fail,E0451
    /// use pplx_space_public_api::PublicVolumeId;
    /// use pplx_space_public_api::mounts::{
    ///     AdmittedMount, MountAccess, MountAdmissionPolicy, RequestedMount, admit_volume_mounts,
    /// };
    ///
    /// let policy = MountAdmissionPolicy { protected_paths: &["/etc"] };
    /// let volume_id = PublicVolumeId::new();
    /// let access = MountAccess::Write;
    /// let data = RequestedMount { volume_id, path: "/data", subpath: None, access };
    /// let admitted = admit_volume_mounts(&[data], &policy).unwrap();
    /// assert_eq!(admitted.len(), 1);
    /// let _ = AdmittedMount { volume_id, path: "/etc".parse().unwrap(), subpath: None, access };
    /// ```
    ///
    /// ```
    /// use pplx_space_public_api::PublicVolumeId;
    /// use pplx_space_public_api::mounts::{
    ///     AdmittedMount, MountAccess, MountAdmissionPolicy, RequestedMount, admit_volume_mounts,
    /// };
    ///
    /// let policy = MountAdmissionPolicy { protected_paths: &["/etc"] };
    /// let volume_id = PublicVolumeId::new();
    /// let access = MountAccess::Write;
    /// let data = RequestedMount { volume_id, path: "/data", subpath: None, access };
    /// let admitted = admit_volume_mounts(&[data], &policy).unwrap();
    /// assert_eq!(admitted.len(), 1);
    /// ```
    fn an_entry_cannot_be_built_from_its_fields() {}

    /// The volume of an entry cannot be changed.
    ///
    /// ```compile_fail,E0616
    /// use pplx_space_public_api::PublicVolumeId;
    /// use pplx_space_public_api::mounts::{
    ///     MountAccess, MountAdmissionPolicy, RequestedMount, admit_volume_mounts,
    /// };
    ///
    /// let policy = MountAdmissionPolicy { protected_paths: &["/etc"] };
    /// let volume_id = PublicVolumeId::new();
    /// let access = MountAccess::Write;
    /// let data = RequestedMount { volume_id, path: "/data", subpath: None, access };
    /// let admitted = admit_volume_mounts(&[data], &policy).unwrap();
    /// assert_eq!(admitted.len(), 1);
    /// let mut entry = admitted.iter().next().unwrap().clone();
    /// entry.volume_id = PublicVolumeId::new();
    /// ```
    ///
    /// ```
    /// use pplx_space_public_api::PublicVolumeId;
    /// use pplx_space_public_api::mounts::{
    ///     MountAccess, MountAdmissionPolicy, RequestedMount, admit_volume_mounts,
    /// };
    ///
    /// let policy = MountAdmissionPolicy { protected_paths: &["/etc"] };
    /// let volume_id = PublicVolumeId::new();
    /// let access = MountAccess::Write;
    /// let data = RequestedMount { volume_id, path: "/data", subpath: None, access };
    /// let admitted = admit_volume_mounts(&[data], &policy).unwrap();
    /// assert_eq!(admitted.len(), 1);
    /// let mut entry = admitted.iter().next().unwrap().clone();
    /// ```
    fn the_volume_of_an_entry_cannot_be_changed() {}

    /// The path of an entry cannot be changed, here to a protected one.
    ///
    /// ```compile_fail,E0616
    /// use pplx_space_public_api::PublicVolumeId;
    /// use pplx_space_public_api::mounts::{
    ///     MountAccess, MountAdmissionPolicy, RequestedMount, admit_volume_mounts,
    /// };
    ///
    /// let policy = MountAdmissionPolicy { protected_paths: &["/etc"] };
    /// let volume_id = PublicVolumeId::new();
    /// let access = MountAccess::Write;
    /// let data = RequestedMount { volume_id, path: "/data", subpath: None, access };
    /// let admitted = admit_volume_mounts(&[data], &policy).unwrap();
    /// assert_eq!(admitted.len(), 1);
    /// let mut entry = admitted.iter().next().unwrap().clone();
    /// entry.path = "/etc".parse().unwrap();
    /// ```
    ///
    /// ```
    /// use pplx_space_public_api::PublicVolumeId;
    /// use pplx_space_public_api::mounts::{
    ///     MountAccess, MountAdmissionPolicy, RequestedMount, admit_volume_mounts,
    /// };
    ///
    /// let policy = MountAdmissionPolicy { protected_paths: &["/etc"] };
    /// let volume_id = PublicVolumeId::new();
    /// let access = MountAccess::Write;
    /// let data = RequestedMount { volume_id, path: "/data", subpath: None, access };
    /// let admitted = admit_volume_mounts(&[data], &policy).unwrap();
    /// assert_eq!(admitted.len(), 1);
    /// let mut entry = admitted.iter().next().unwrap().clone();
    /// ```
    fn the_path_of_an_entry_cannot_be_changed() {}

    /// The subpath of an entry cannot be changed.
    ///
    /// ```compile_fail,E0616
    /// use pplx_space_public_api::PublicVolumeId;
    /// use pplx_space_public_api::mounts::{
    ///     MountAccess, MountAdmissionPolicy, RequestedMount, admit_volume_mounts,
    /// };
    ///
    /// let policy = MountAdmissionPolicy { protected_paths: &["/etc"] };
    /// let volume_id = PublicVolumeId::new();
    /// let access = MountAccess::Write;
    /// let data = RequestedMount { volume_id, path: "/data", subpath: None, access };
    /// let admitted = admit_volume_mounts(&[data], &policy).unwrap();
    /// assert_eq!(admitted.len(), 1);
    /// let mut entry = admitted.iter().next().unwrap().clone();
    /// entry.subpath = None;
    /// ```
    ///
    /// ```
    /// use pplx_space_public_api::PublicVolumeId;
    /// use pplx_space_public_api::mounts::{
    ///     MountAccess, MountAdmissionPolicy, RequestedMount, admit_volume_mounts,
    /// };
    ///
    /// let policy = MountAdmissionPolicy { protected_paths: &["/etc"] };
    /// let volume_id = PublicVolumeId::new();
    /// let access = MountAccess::Write;
    /// let data = RequestedMount { volume_id, path: "/data", subpath: None, access };
    /// let admitted = admit_volume_mounts(&[data], &policy).unwrap();
    /// assert_eq!(admitted.len(), 1);
    /// let mut entry = admitted.iter().next().unwrap().clone();
    /// ```
    fn the_subpath_of_an_entry_cannot_be_changed() {}

    /// The access of an entry cannot be changed.
    ///
    /// ```compile_fail,E0616
    /// use pplx_space_public_api::PublicVolumeId;
    /// use pplx_space_public_api::mounts::{
    ///     MountAccess, MountAdmissionPolicy, RequestedMount, admit_volume_mounts,
    /// };
    ///
    /// let policy = MountAdmissionPolicy { protected_paths: &["/etc"] };
    /// let volume_id = PublicVolumeId::new();
    /// let access = MountAccess::Write;
    /// let data = RequestedMount { volume_id, path: "/data", subpath: None, access };
    /// let admitted = admit_volume_mounts(&[data], &policy).unwrap();
    /// assert_eq!(admitted.len(), 1);
    /// let mut entry = admitted.iter().next().unwrap().clone();
    /// entry.access = MountAccess::Read;
    /// ```
    ///
    /// ```
    /// use pplx_space_public_api::PublicVolumeId;
    /// use pplx_space_public_api::mounts::{
    ///     MountAccess, MountAdmissionPolicy, RequestedMount, admit_volume_mounts,
    /// };
    ///
    /// let policy = MountAdmissionPolicy { protected_paths: &["/etc"] };
    /// let volume_id = PublicVolumeId::new();
    /// let access = MountAccess::Write;
    /// let data = RequestedMount { volume_id, path: "/data", subpath: None, access };
    /// let admitted = admit_volume_mounts(&[data], &policy).unwrap();
    /// assert_eq!(admitted.len(), 1);
    /// let mut entry = admitted.iter().next().unwrap().clone();
    /// ```
    fn the_access_of_an_entry_cannot_be_changed() {}

    /// Two lists admitted apart cannot be joined into one admitted result.
    ///
    /// ```compile_fail,E0277
    /// use pplx_space_public_api::PublicVolumeId;
    /// use pplx_space_public_api::mounts::{
    ///     MountAccess, MountAdmissionPolicy, RequestedMount, admit_volume_mounts,
    /// };
    ///
    /// let policy = MountAdmissionPolicy { protected_paths: &["/etc"] };
    /// let volume_id = PublicVolumeId::new();
    /// let access = MountAccess::Write;
    /// let data = RequestedMount { volume_id, path: "/data", subpath: None, access };
    /// let data_in = RequestedMount { volume_id, path: "/data/in", subpath: None, access };
    /// // Admitted together, the two paths overlap.
    /// assert!(admit_volume_mounts(&[data, data_in], &policy).is_err());
    /// let mut both = admit_volume_mounts(&[data], &policy).unwrap();
    /// let other = admit_volume_mounts(&[data_in], &policy).unwrap();
    /// both = both.iter().chain(other.iter()).cloned().collect::<Vec<_>>().into();
    /// ```
    ///
    /// ```
    /// use pplx_space_public_api::PublicVolumeId;
    /// use pplx_space_public_api::mounts::{
    ///     MountAccess, MountAdmissionPolicy, RequestedMount, admit_volume_mounts,
    /// };
    ///
    /// let policy = MountAdmissionPolicy { protected_paths: &["/etc"] };
    /// let volume_id = PublicVolumeId::new();
    /// let access = MountAccess::Write;
    /// let data = RequestedMount { volume_id, path: "/data", subpath: None, access };
    /// let data_in = RequestedMount { volume_id, path: "/data/in", subpath: None, access };
    /// // Admitted together, the two paths overlap.
    /// assert!(admit_volume_mounts(&[data, data_in], &policy).is_err());
    /// let mut both = admit_volume_mounts(&[data], &policy).unwrap();
    /// let other = admit_volume_mounts(&[data_in], &policy).unwrap();
    /// ```
    fn two_admitted_results_cannot_be_joined() {}
}

#[cfg(test)]
mod tests;
