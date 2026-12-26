//! Admission of the mounts of one sandbox.
//!
//! [`admit_volume_mounts`] takes the whole mount list a sandbox would have and
//! returns it in canonical form, or the first reason to refuse it. It is pure:
//! it looks up no volume and reads no policy of its own. The caller passes the
//! protected paths and the source types it serves.

use std::fmt;
use std::str::FromStr;

use pplx_space_guest_process::{
    GuestPath, RelativeGuestPath, VolumeMountPathError, normalize_volume_mount_subpath,
    validate_volume_mount_paths,
};

use crate::PublicVolumeId;
use crate::limits::{
    MAX_MOUNT_BUCKET_BYTES, MAX_MOUNT_CREDENTIAL_REFERENCE_ID_BYTES, MAX_MOUNT_HOST_PATH_BYTES,
    MAX_MOUNT_PREFIX_BYTES, MAX_VOLUME_MOUNT_PATH_BYTES,
};

/// The `reason` detail of a refused mount. [`MountRejectReason::as_str`] gives
/// the wire string a client matches on.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum MountRejectReason {
    /// `mount_source_unsupported`: a source of a type the deployment does not
    /// serve.
    SourceUnsupported,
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
    const ALL: [Self; 5] = [
        Self::SourceUnsupported,
        Self::PathInvalid,
        Self::PathOverlap,
        Self::PathReserved,
        Self::SubpathInvalid,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::SourceUnsupported => "mount_source_unsupported",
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

/// How a sandbox may use a mount. In JSON it is `"read"` or `"write"`.
/// Admission accepts only [`MountAccess::Write`] for now.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "snake_case"))]
pub enum MountAccess {
    Read,
    Write,
}

/// Reads only the JSON strings `"read"` and `"write"`, and refuses every other
/// string with one fixed text. The derived reader of an enum puts such a
/// string into its refusal, and it also reads an object whose one member has
/// the name of a variant.
#[cfg(feature = "serde")]
impl<'de> serde::Deserialize<'de> for MountAccess {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Text;

        impl serde::de::Visitor<'_> for Text {
            type Value = MountAccess;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a mount access string")
            }

            fn visit_str<E: serde::de::Error>(self, text: &str) -> Result<MountAccess, E> {
                match text {
                    "read" => Ok(MountAccess::Read),
                    "write" => Ok(MountAccess::Write),
                    _ => Err(E::custom(
                        "unknown mount access, expected `read` or `write`",
                    )),
                }
            }
        }

        deserializer.deserialize_str(Text)
    }
}

/// Where the data of a mount comes from. In JSON it is an object tagged by
/// `"type"`.
///
/// Its `Debug` shows `host_path`, `bucket`, `prefix` and
/// `credential_reference_id` as `<redacted>`, because they are caller text.
#[derive(Clone, Eq, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
#[cfg_attr(feature = "serde", serde(tag = "type", rename_all = "snake_case"))]
pub enum MountSource {
    /// A volume of the caller's organization.
    Volume { volume_id: PublicVolumeId },
    /// A directory of the host that runs the sandbox.
    Local { host_path: String },
    /// The objects of a bucket whose keys start with `prefix`; an empty
    /// `prefix` is the whole bucket.
    ObjectStore {
        bucket: String,
        prefix: String,
        credential_reference_id: String,
    },
}

// A derived reader also takes a positional array, so the source is read by
// hand: only from an object. The derived reader of the fields inside keeps
// the answers for an unknown, a repeated and a missing field and for an
// unknown type.
#[cfg(feature = "serde")]
impl<'de> serde::Deserialize<'de> for MountSource {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(serde::Deserialize)]
        #[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
        enum Fields {
            Volume {
                volume_id: PublicVolumeId,
            },
            Local {
                host_path: String,
            },
            ObjectStore {
                bucket: String,
                prefix: String,
                credential_reference_id: String,
            },
        }

        Ok(match read_object(deserializer, "a mount source object")? {
            Fields::Volume { volume_id } => Self::Volume { volume_id },
            Fields::Local { host_path } => Self::Local { host_path },
            Fields::ObjectStore {
                bucket,
                prefix,
                credential_reference_id,
            } => Self::ObjectStore {
                bucket,
                prefix,
                credential_reference_id,
            },
        })
    }
}

impl MountSource {
    pub const fn source_type(&self) -> MountSourceType {
        match self {
            Self::Volume { .. } => MountSourceType::Volume,
            Self::Local { .. } => MountSourceType::Local,
            Self::ObjectStore { .. } => MountSourceType::ObjectStore,
        }
    }
}

impl fmt::Debug for MountSource {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let redacted = format_args!("<redacted>");
        match self {
            Self::Volume { volume_id } => formatter
                .debug_struct("Volume")
                .field("volume_id", volume_id)
                .finish(),
            Self::Local { .. } => formatter
                .debug_struct("Local")
                .field("host_path", &redacted)
                .finish(),
            Self::ObjectStore { .. } => formatter
                .debug_struct("ObjectStore")
                .field("bucket", &redacted)
                .field("prefix", &redacted)
                .field("credential_reference_id", &redacted)
                .finish(),
        }
    }
}

/// The type of a [`MountSource`], without its fields.
/// [`MountSourceType::as_str`] gives the value of `"type"` in JSON.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum MountSourceType {
    Volume,
    Local,
    ObjectStore,
}

impl MountSourceType {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Volume => "volume",
            Self::Local => "local",
            Self::ObjectStore => "object_store",
        }
    }
}

/// A text field of a [`MountSource`] that has a length cap.
/// [`MountSourceField::as_str`] gives its name in JSON.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum MountSourceField {
    HostPath,
    Bucket,
    Prefix,
    CredentialReferenceId,
}

impl MountSourceField {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::HostPath => "host_path",
            Self::Bucket => "bucket",
            Self::Prefix => "prefix",
            Self::CredentialReferenceId => "credential_reference_id",
        }
    }

    const fn max_bytes(self) -> usize {
        match self {
            Self::HostPath => MAX_MOUNT_HOST_PATH_BYTES,
            Self::Bucket => MAX_MOUNT_BUCKET_BYTES,
            Self::Prefix => MAX_MOUNT_PREFIX_BYTES,
            Self::CredentialReferenceId => MAX_MOUNT_CREDENTIAL_REFERENCE_ID_BYTES,
        }
    }

    const fn may_be_empty(self) -> bool {
        matches!(self, Self::Prefix)
    }
}

impl fmt::Display for MountSourceField {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// One entry of a sandbox's mount list, as the caller gave it.
///
/// Reading an entry from JSON checks its shape only. The length caps of the
/// source fields are checked by [`admit_volume_mounts`], not by the read, so
/// an entry that was read may still be over a cap.
///
/// Its `Debug` shows `path` and `subpath` as `<redacted>`, because they are
/// caller text, and the source as [`MountSource`] shows itself.
#[derive(Clone, Eq, PartialEq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct RequestedMount {
    pub path: String,
    pub access: MountAccess,
    /// A directory inside the source; `None` mounts the root of the source.
    #[cfg_attr(feature = "serde", serde(skip_serializing_if = "Option::is_none"))]
    pub subpath: Option<String>,
    pub source: MountSource,
}

// Read by hand for the reason given at the reader of `MountSource`.
#[cfg(feature = "serde")]
impl<'de> serde::Deserialize<'de> for RequestedMount {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Fields {
            path: String,
            access: MountAccess,
            #[serde(default)]
            subpath: Option<String>,
            source: MountSource,
        }

        let Fields {
            path,
            access,
            subpath,
            source,
        } = read_object(deserializer, "a mount entry object")?;
        Ok(Self {
            path,
            access,
            subpath,
            source,
        })
    }
}

/// Reads `F` from a JSON object and refuses every other JSON value with
/// `expecting` as the name of what it wanted. The object is handed on as it
/// arrives, not collected first, so a repeated field is still seen.
#[cfg(feature = "serde")]
fn read_object<'de, D, F>(deserializer: D, expecting: &'static str) -> Result<F, D::Error>
where
    D: serde::Deserializer<'de>,
    F: serde::Deserialize<'de>,
{
    struct Object<F> {
        expecting: &'static str,
        fields: std::marker::PhantomData<F>,
    }

    impl<'de, F: serde::Deserialize<'de>> serde::de::Visitor<'de> for Object<F> {
        type Value = F;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str(self.expecting)
        }

        fn visit_map<A: serde::de::MapAccess<'de>>(self, map: A) -> Result<F, A::Error> {
            F::deserialize(serde::de::value::MapAccessDeserializer::new(map))
        }
    }

    deserializer.deserialize_map(Object {
        expecting,
        fields: std::marker::PhantomData,
    })
}

impl fmt::Debug for RequestedMount {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let redacted = format_args!("<redacted>");
        formatter
            .debug_struct("RequestedMount")
            .field("path", &redacted)
            .field("access", &self.access)
            .field("subpath", &self.subpath.as_ref().map(|_| redacted))
            .field("source", &self.source)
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
    source: MountSource,
    path: GuestPath,
    subpath: Option<RelativeGuestPath>,
    access: MountAccess,
}

impl AdmittedMount {
    /// The source, as the caller gave it.
    pub fn source(&self) -> &MountSource {
        &self.source
    }

    /// The mount path, in canonical form.
    pub fn path(&self) -> &GuestPath {
        &self.path
    }

    /// The directory inside the source, in canonical form; `None` mounts the
    /// root of the source.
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

/// What a deployment forbids as a mount path and which source types it serves.
/// Data only: this crate has no default for either list.
#[derive(Clone, Copy, Debug)]
pub struct MountAdmissionPolicy<'a> {
    /// Absolute guest paths. A mount path may not equal one, sit under one, or
    /// contain one.
    pub protected_paths: &'a [&'a str],
    /// The source types the deployment serves. An entry of any other type is
    /// refused, so an empty list refuses every entry.
    pub served_source_types: &'a [MountSourceType],
}

/// Why a mount list was refused. It names entries by zero-based index and never
/// carries text of the caller: no path, subpath or source field.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum MountAdmissionError {
    #[error("mounts[{index}].source.{field} must not be empty")]
    SourceFieldEmpty {
        index: usize,
        field: MountSourceField,
    },
    #[error("mounts[{index}].source.{field} exceeds {max_bytes} bytes")]
    SourceFieldTooLong {
        index: usize,
        field: MountSourceField,
        max_bytes: usize,
    },
    #[error("mounts[{index}].source.{field} must not contain NUL")]
    SourceFieldContainsNul {
        index: usize,
        field: MountSourceField,
    },
    #[error("mounts[{index}].source.type is not supported")]
    SourceUnsupported { index: usize },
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
            Self::SourceUnsupported { .. } => Some(MountRejectReason::SourceUnsupported),
            Self::PathInvalid { .. } => Some(MountRejectReason::PathInvalid),
            Self::PathReserved { .. } => Some(MountRejectReason::PathReserved),
            Self::PathOverlap { .. } => Some(MountRejectReason::PathOverlap),
            Self::SubpathInvalid { .. } => Some(MountRejectReason::SubpathInvalid),
            Self::SourceFieldEmpty { .. }
            | Self::SourceFieldTooLong { .. }
            | Self::SourceFieldContainsNul { .. }
            | Self::AccessUnsupported { .. }
            | Self::InvalidPolicy { .. } => None,
        }
    }

    /// The request field at fault, named as in the request body. `None` when
    /// the request is not at fault.
    pub fn field(&self) -> Option<String> {
        match *self {
            Self::SourceFieldEmpty { index, field }
            | Self::SourceFieldTooLong { index, field, .. }
            | Self::SourceFieldContainsNul { index, field } => {
                Some(format!("mounts[{index}].source.{field}"))
            }
            Self::SourceUnsupported { index } => Some(format!("mounts[{index}].source.type")),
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
/// First the length caps of the source fields are checked for the whole list:
/// a field is refused when it is empty and may not be, when it is over its
/// cap in bytes, or when it holds a NUL byte, in that order. Then the source
/// type, access and subpath are checked entry by entry, first entry first, and
/// for one entry in that order. Then all paths are checked together by
/// [`validate_volume_mount_paths`], which gives the rules for a path. Subpaths
/// are not compared with each other, so one source may be mounted at two
/// paths.
pub fn admit_volume_mounts(
    requested: &[RequestedMount],
    policy: &MountAdmissionPolicy<'_>,
) -> Result<AdmittedMounts, MountAdmissionError> {
    use MountAdmissionError as Error;

    for (index, mount) in requested.iter().enumerate() {
        check_source_fields(index, &mount.source)?;
    }

    let mut subpaths = Vec::with_capacity(requested.len());
    for (index, mount) in requested.iter().enumerate() {
        if !policy
            .served_source_types
            .contains(&mount.source.source_type())
        {
            return Err(Error::SourceUnsupported { index });
        }
        if mount.access != MountAccess::Write {
            return Err(Error::AccessUnsupported { index });
        }
        let subpath = mount.subpath.as_deref().map(normalize_volume_mount_subpath);
        subpaths.push(
            subpath
                .transpose()
                .map_err(|_| Error::SubpathInvalid { index })?,
        );
    }

    let destinations: Vec<_> = requested.iter().map(|mount| mount.path.as_str()).collect();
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
    if let Some(index) = paths
        .iter()
        .position(|path| path.expose().len() > MAX_VOLUME_MOUNT_PATH_BYTES)
    {
        return Err(Error::PathInvalid { index });
    }

    let entries = requested
        .iter()
        .zip(paths)
        .zip(subpaths)
        .map(|((mount, path), subpath)| AdmittedMount {
            source: mount.source.clone(),
            path,
            subpath,
            access: mount.access,
        })
        .collect();
    Ok(AdmittedMounts { entries })
}

fn check_source_fields(index: usize, source: &MountSource) -> Result<(), MountAdmissionError> {
    use MountSourceField as Field;

    match source {
        MountSource::Volume { .. } => Ok(()),
        MountSource::Local { host_path } => check_source_field(index, Field::HostPath, host_path),
        MountSource::ObjectStore {
            bucket,
            prefix,
            credential_reference_id,
        } => {
            check_source_field(index, Field::Bucket, bucket)?;
            check_source_field(index, Field::Prefix, prefix)?;
            check_source_field(index, Field::CredentialReferenceId, credential_reference_id)
        }
    }
}

fn check_source_field(
    index: usize,
    field: MountSourceField,
    value: &str,
) -> Result<(), MountAdmissionError> {
    use MountAdmissionError as Error;

    if value.is_empty() && !field.may_be_empty() {
        return Err(Error::SourceFieldEmpty { index, field });
    }
    let max_bytes = field.max_bytes();
    if value.len() > max_bytes {
        return Err(Error::SourceFieldTooLong {
            index,
            field,
            max_bytes,
        });
    }
    if value.contains('\0') {
        return Err(Error::SourceFieldContainsNul { index, field });
    }
    Ok(())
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
    ///     AdmittedMount, MountAccess, MountAdmissionPolicy, MountSource, MountSourceType,
    ///     RequestedMount, admit_volume_mounts,
    /// };
    ///
    /// let served_source_types = &[MountSourceType::Volume];
    /// let policy = MountAdmissionPolicy { protected_paths: &["/etc"], served_source_types };
    /// let source = MountSource::Volume { volume_id: PublicVolumeId::new() };
    /// let access = MountAccess::Write;
    /// let path = "/data".into();
    /// let data = RequestedMount { path, access, subpath: None, source: source.clone() };
    /// let admitted = admit_volume_mounts(&[data], &policy).unwrap();
    /// assert_eq!(admitted.len(), 1);
    /// let _ = AdmittedMount { source, path: "/etc".parse().unwrap(), subpath: None, access };
    /// ```
    ///
    /// ```
    /// use pplx_space_public_api::PublicVolumeId;
    /// use pplx_space_public_api::mounts::{
    ///     AdmittedMount, MountAccess, MountAdmissionPolicy, MountSource, MountSourceType,
    ///     RequestedMount, admit_volume_mounts,
    /// };
    ///
    /// let served_source_types = &[MountSourceType::Volume];
    /// let policy = MountAdmissionPolicy { protected_paths: &["/etc"], served_source_types };
    /// let source = MountSource::Volume { volume_id: PublicVolumeId::new() };
    /// let access = MountAccess::Write;
    /// let path = "/data".into();
    /// let data = RequestedMount { path, access, subpath: None, source: source.clone() };
    /// let admitted = admit_volume_mounts(&[data], &policy).unwrap();
    /// assert_eq!(admitted.len(), 1);
    /// ```
    fn an_entry_cannot_be_built_from_its_fields() {}

    /// The source of an entry cannot be changed, here to a type the policy does
    /// not serve.
    ///
    /// ```compile_fail,E0616
    /// use pplx_space_public_api::PublicVolumeId;
    /// use pplx_space_public_api::mounts::{
    ///     MountAccess, MountAdmissionPolicy, MountSource, MountSourceType, RequestedMount,
    ///     admit_volume_mounts,
    /// };
    ///
    /// let served_source_types = &[MountSourceType::Volume];
    /// let policy = MountAdmissionPolicy { protected_paths: &["/etc"], served_source_types };
    /// let source = MountSource::Volume { volume_id: PublicVolumeId::new() };
    /// let access = MountAccess::Write;
    /// let data = RequestedMount { path: "/data".into(), access, subpath: None, source };
    /// let admitted = admit_volume_mounts(&[data], &policy).unwrap();
    /// assert_eq!(admitted.len(), 1);
    /// let mut entry = admitted.iter().next().unwrap().clone();
    /// entry.source = MountSource::Local { host_path: "/srv".into() };
    /// ```
    ///
    /// ```
    /// use pplx_space_public_api::PublicVolumeId;
    /// use pplx_space_public_api::mounts::{
    ///     MountAccess, MountAdmissionPolicy, MountSource, MountSourceType, RequestedMount,
    ///     admit_volume_mounts,
    /// };
    ///
    /// let served_source_types = &[MountSourceType::Volume];
    /// let policy = MountAdmissionPolicy { protected_paths: &["/etc"], served_source_types };
    /// let source = MountSource::Volume { volume_id: PublicVolumeId::new() };
    /// let access = MountAccess::Write;
    /// let data = RequestedMount { path: "/data".into(), access, subpath: None, source };
    /// let admitted = admit_volume_mounts(&[data], &policy).unwrap();
    /// assert_eq!(admitted.len(), 1);
    /// let mut entry = admitted.iter().next().unwrap().clone();
    /// ```
    fn the_source_of_an_entry_cannot_be_changed() {}

    /// The path of an entry cannot be changed, here to a protected one.
    ///
    /// ```compile_fail,E0616
    /// use pplx_space_public_api::PublicVolumeId;
    /// use pplx_space_public_api::mounts::{
    ///     MountAccess, MountAdmissionPolicy, MountSource, MountSourceType, RequestedMount,
    ///     admit_volume_mounts,
    /// };
    ///
    /// let served_source_types = &[MountSourceType::Volume];
    /// let policy = MountAdmissionPolicy { protected_paths: &["/etc"], served_source_types };
    /// let source = MountSource::Volume { volume_id: PublicVolumeId::new() };
    /// let access = MountAccess::Write;
    /// let data = RequestedMount { path: "/data".into(), access, subpath: None, source };
    /// let admitted = admit_volume_mounts(&[data], &policy).unwrap();
    /// assert_eq!(admitted.len(), 1);
    /// let mut entry = admitted.iter().next().unwrap().clone();
    /// entry.path = "/etc".parse().unwrap();
    /// ```
    ///
    /// ```
    /// use pplx_space_public_api::PublicVolumeId;
    /// use pplx_space_public_api::mounts::{
    ///     MountAccess, MountAdmissionPolicy, MountSource, MountSourceType, RequestedMount,
    ///     admit_volume_mounts,
    /// };
    ///
    /// let served_source_types = &[MountSourceType::Volume];
    /// let policy = MountAdmissionPolicy { protected_paths: &["/etc"], served_source_types };
    /// let source = MountSource::Volume { volume_id: PublicVolumeId::new() };
    /// let access = MountAccess::Write;
    /// let data = RequestedMount { path: "/data".into(), access, subpath: None, source };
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
    ///     MountAccess, MountAdmissionPolicy, MountSource, MountSourceType, RequestedMount,
    ///     admit_volume_mounts,
    /// };
    ///
    /// let served_source_types = &[MountSourceType::Volume];
    /// let policy = MountAdmissionPolicy { protected_paths: &["/etc"], served_source_types };
    /// let source = MountSource::Volume { volume_id: PublicVolumeId::new() };
    /// let access = MountAccess::Write;
    /// let data = RequestedMount { path: "/data".into(), access, subpath: None, source };
    /// let admitted = admit_volume_mounts(&[data], &policy).unwrap();
    /// assert_eq!(admitted.len(), 1);
    /// let mut entry = admitted.iter().next().unwrap().clone();
    /// entry.subpath = None;
    /// ```
    ///
    /// ```
    /// use pplx_space_public_api::PublicVolumeId;
    /// use pplx_space_public_api::mounts::{
    ///     MountAccess, MountAdmissionPolicy, MountSource, MountSourceType, RequestedMount,
    ///     admit_volume_mounts,
    /// };
    ///
    /// let served_source_types = &[MountSourceType::Volume];
    /// let policy = MountAdmissionPolicy { protected_paths: &["/etc"], served_source_types };
    /// let source = MountSource::Volume { volume_id: PublicVolumeId::new() };
    /// let access = MountAccess::Write;
    /// let data = RequestedMount { path: "/data".into(), access, subpath: None, source };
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
    ///     MountAccess, MountAdmissionPolicy, MountSource, MountSourceType, RequestedMount,
    ///     admit_volume_mounts,
    /// };
    ///
    /// let served_source_types = &[MountSourceType::Volume];
    /// let policy = MountAdmissionPolicy { protected_paths: &["/etc"], served_source_types };
    /// let source = MountSource::Volume { volume_id: PublicVolumeId::new() };
    /// let access = MountAccess::Write;
    /// let data = RequestedMount { path: "/data".into(), access, subpath: None, source };
    /// let admitted = admit_volume_mounts(&[data], &policy).unwrap();
    /// assert_eq!(admitted.len(), 1);
    /// let mut entry = admitted.iter().next().unwrap().clone();
    /// entry.access = MountAccess::Read;
    /// ```
    ///
    /// ```
    /// use pplx_space_public_api::PublicVolumeId;
    /// use pplx_space_public_api::mounts::{
    ///     MountAccess, MountAdmissionPolicy, MountSource, MountSourceType, RequestedMount,
    ///     admit_volume_mounts,
    /// };
    ///
    /// let served_source_types = &[MountSourceType::Volume];
    /// let policy = MountAdmissionPolicy { protected_paths: &["/etc"], served_source_types };
    /// let source = MountSource::Volume { volume_id: PublicVolumeId::new() };
    /// let access = MountAccess::Write;
    /// let data = RequestedMount { path: "/data".into(), access, subpath: None, source };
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
    ///     MountAccess, MountAdmissionPolicy, MountSource, MountSourceType, RequestedMount,
    ///     admit_volume_mounts,
    /// };
    ///
    /// let served_source_types = &[MountSourceType::Volume];
    /// let policy = MountAdmissionPolicy { protected_paths: &["/etc"], served_source_types };
    /// let source = MountSource::Volume { volume_id: PublicVolumeId::new() };
    /// let access = MountAccess::Write;
    /// let entry = |path: &str| RequestedMount {
    ///     path: path.into(),
    ///     access,
    ///     subpath: None,
    ///     source: source.clone(),
    /// };
    /// let (data, data_in) = (entry("/data"), entry("/data/in"));
    /// // Admitted together, the two paths overlap.
    /// assert!(admit_volume_mounts(&[data.clone(), data_in.clone()], &policy).is_err());
    /// let mut both = admit_volume_mounts(&[data], &policy).unwrap();
    /// let other = admit_volume_mounts(&[data_in], &policy).unwrap();
    /// both = both.iter().chain(other.iter()).cloned().collect::<Vec<_>>().into();
    /// ```
    ///
    /// ```
    /// use pplx_space_public_api::PublicVolumeId;
    /// use pplx_space_public_api::mounts::{
    ///     MountAccess, MountAdmissionPolicy, MountSource, MountSourceType, RequestedMount,
    ///     admit_volume_mounts,
    /// };
    ///
    /// let served_source_types = &[MountSourceType::Volume];
    /// let policy = MountAdmissionPolicy { protected_paths: &["/etc"], served_source_types };
    /// let source = MountSource::Volume { volume_id: PublicVolumeId::new() };
    /// let access = MountAccess::Write;
    /// let entry = |path: &str| RequestedMount {
    ///     path: path.into(),
    ///     access,
    ///     subpath: None,
    ///     source: source.clone(),
    /// };
    /// let (data, data_in) = (entry("/data"), entry("/data/in"));
    /// // Admitted together, the two paths overlap.
    /// assert!(admit_volume_mounts(&[data.clone(), data_in.clone()], &policy).is_err());
    /// let mut both = admit_volume_mounts(&[data], &policy).unwrap();
    /// let other = admit_volume_mounts(&[data_in], &policy).unwrap();
    /// ```
    fn two_admitted_results_cannot_be_joined() {}
}

#[cfg(test)]
mod tests;
