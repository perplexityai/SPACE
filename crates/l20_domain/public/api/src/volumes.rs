//! Public contract for volumes: block devices a tenant mounts at one or
//! more disjoint paths in one sandbox.
//!
//! Interfaces only. No route serves these types yet: the paths below are not
//! in [`crate::routes::NATIVE_V1_OPERATIONS`], so neither OpenAPI document
//! names them. The routes that will serve them ship `incubating-hidden`
//! ([`crate::routes::NativeOperationStatus::IncubatingHidden`]).
//!
//! - Sandbox creation takes a [`SandboxCreateMounts`] fragment. It is not
//!   part of the published [`crate::CreateSandboxRequest`] yet.
//! - `POST /v1/volumes` takes a [`CreateVolumeRequest`] and answers 201 with a
//!   [`PublicVolume`].
//! - `GET /v1/volumes/{volume_id}` answers 200 with a [`PublicVolume`].
//! - `DELETE /v1/volumes/{volume_id}` answers 204, for an `available` volume.
//! - `POST /v1/sandboxes/{sandbox_id}/mounts` takes a [`MountVolumeRequest`]
//!   and answers 202 with a [`crate::SandboxOperationResponse`]; poll its
//!   operation, of kind [`ATTACH_VOLUME_OPERATION_KIND`] on target type
//!   [`crate::OperationTargetType::Volume`], on `GET /v1/operations/{id}`.
//!
//! The POSTs require an `Idempotency-Key`. A refusal before any operation
//! starts is a [`VolumeApiError`], which uses the existing public error codes
//! and names its case in a `reason` detail where the code alone is ambiguous.

use std::fmt;

use pplx_space_guest_process::validate_guest_path_input;
use pplx_space_volume_model::{VolumeAccess, VolumeFailureReason, VolumeId, VolumeSubpath};

#[cfg(feature = "serde")]
use serde::{Deserialize, Deserializer, Serialize, Serializer, de};

use crate::{
    CONFLICT_REASON_DETAIL_KEY, CONFLICT_REASON_SANDBOX_NOT_RUNNING, IdempotencyKey, OperationId,
    PublicEnumParseError, PublicErrorCode, PublicErrorDetail, PublicIdParseError, PublicSandboxId,
    SandboxOperationResponse,
};
use std::str::FromStr;
use uuid::Uuid;

pub const PUBLIC_VOLUME_ID_PREFIX: &str = "vol_";

/// `POST`: create a volume.
pub const VOLUMES_PATH: &str = "/v1/volumes";
/// `GET`: read a volume. `DELETE`: delete an `available` volume.
pub const VOLUME_PATH: &str = "/v1/volumes/{volume_id}";
/// `POST`: mount a volume in a sandbox.
pub const SANDBOX_MOUNTS_PATH: &str = "/v1/sandboxes/{sandbox_id}/mounts";

/// The `kind` of the operation a mount starts.
///
/// A string rather than an [`crate::OperationKind`] variant: that type's
/// known values are the `examples` of its schema in every OpenAPI document,
/// including the frozen M1 contract, so a variant would publish this hidden
/// kind before any route serves it. It becomes a variant when the routes ship.
pub const ATTACH_VOLUME_OPERATION_KIND: &str = "attach_volume";

/// How long an `available` volume no sandbox has used lives after creation.
/// The clock pauses while the volume is `attaching`; an `attached` volume
/// lives as long as its sandbox.
pub const UNUSED_VOLUME_EXPIRY: time::Duration = time::Duration::days(30);

pub const INVALID_REQUEST_REASON_VOLUME_PATH_INVALID: &str = "volume_path_invalid";
pub const INVALID_REQUEST_REASON_VOLUME_PATH_RESERVED: &str = "volume_path_reserved";
pub const INVALID_REQUEST_REASON_VOLUME_SUBPATH_INVALID: &str = "volume_subpath_invalid";

/// [`CONFLICT_REASON_DETAIL_KEY`] value of an `invalid_request` for a mount
/// path that is, contains, or is inside another mount's path in the sandbox.
pub const INVALID_REQUEST_REASON_VOLUME_PATH_OVERLAP: &str = "volume_path_overlap";

/// [`CONFLICT_REASON_DETAIL_KEY`] value of a `conflict` for a volume that is
/// busy, bound to another sandbox, or not available for deletion.
pub const CONFLICT_REASON_VOLUME_IN_USE: &str = "volume_in_use";

/// [`CONFLICT_REASON_DETAIL_KEY`] value of a `failed_precondition` for a
/// sandbox whose runtime cannot attach a volume while it runs.
pub const FAILED_PRECONDITION_REASON_LIVE_ATTACH_UNSUPPORTED: &str = "live_attach_unsupported";

prefixed_uuid_type!(PublicVolumeId, PUBLIC_VOLUME_ID_PREFIX);

/// The UUID is the volume's [`VolumeId`]; `vol_` is only the public spelling.
impl From<VolumeId> for PublicVolumeId {
    fn from(value: VolumeId) -> Self {
        Self::from_uuid(value.as_uuid())
    }
}

impl From<PublicVolumeId> for VolumeId {
    fn from(value: PublicVolumeId) -> Self {
        Self::from_uuid(value.as_uuid())
    }
}

wire_enum!(PublicVolumeAccess, "volume access", {
    Write => "write",
});

impl From<VolumeAccess> for PublicVolumeAccess {
    fn from(value: VolumeAccess) -> Self {
        match value {
            VolumeAccess::Write => Self::Write,
        }
    }
}

impl From<PublicVolumeAccess> for VolumeAccess {
    fn from(value: PublicVolumeAccess) -> Self {
        match value {
            PublicVolumeAccess::Write => Self::Write,
        }
    }
}

open_wire_enum!(VolumeLifetime, "volume lifetime", {
    Sandbox => "sandbox",
});

open_wire_enum!(VolumeState, "volume state", {
    Available => "available",
    Attaching => "attaching",
    Attached => "attached",
    FailedBound => "failed_bound",
});

open_wire_enum!(PublicVolumeFailureReason, "volume failure reason", {
    PathNotEmpty => "path_not_empty",
    DeviceAttachFailed => "device_attach_failed",
    MountFailed => "mount_failed",
    AttachOutcomeUnknown => "attach_outcome_unknown",
});

impl From<VolumeFailureReason> for PublicVolumeFailureReason {
    fn from(value: VolumeFailureReason) -> Self {
        match value {
            VolumeFailureReason::PathNotEmpty => Self::PathNotEmpty,
            VolumeFailureReason::DeviceAttachFailed => Self::DeviceAttachFailed,
            VolumeFailureReason::MountFailed => Self::MountFailed,
            VolumeFailureReason::AttachOutcomeUnknown => Self::AttachOutcomeUnknown,
        }
    }
}

/// `POST /v1/volumes`. The tenant is the authenticated caller's; the body
/// names no owner.
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CreateVolumeRequest {
    /// Size limit in MiB; must be positive.
    pub limit_mib: u64,
}

/// The mount list for sandbox creation. Keep it separate from the published
/// request until create failure semantics and operation IDs are settled.
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct SandboxCreateMounts {
    #[cfg_attr(feature = "serde", serde(default))]
    pub mounts: Vec<MountVolumeRequest>,
}

impl SandboxCreateMounts {
    /// Check the entire list before reserving any volume. Reusing a volume
    /// is allowed; reusing or nesting a target path is not.
    pub fn validate(&self, protected_paths: &[String]) -> Result<(), VolumeApiError> {
        for (index, mount) in self.mounts.iter().enumerate() {
            mount.validate(protected_paths)?;
            if self
                .mounts
                .iter()
                .take(index)
                .any(|other| mount_paths_overlap(&mount.path, &other.path))
            {
                return Err(VolumeApiError::PathOverlap);
            }
        }
        Ok(())
    }
}

/// One entry in [`SandboxCreateMounts`], also the body of a live mount at
/// `POST /v1/sandboxes/{sandbox_id}/mounts`.
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MountVolumeRequest {
    /// Optional on the wire so a body without it answers the contract's own
    /// [`VolumeApiError::MissingVolumeId`] rather than a decoder message.
    #[cfg_attr(feature = "serde", serde(default))]
    #[cfg_attr(
        feature = "schema",
        schemars(schema_with = "crate::schema::public_volume_id")
    )]
    pub volume_id: Option<PublicVolumeId>,
    /// Absolute path inside the sandbox.
    pub path: String,
    /// Relative directory inside the volume. Omit to mount the whole volume.
    #[cfg_attr(
        feature = "serde",
        serde(default, skip_serializing_if = "Option::is_none")
    )]
    pub subpath: Option<String>,
    pub access: PublicVolumeAccess,
}

impl MountVolumeRequest {
    /// The caller supplies the sandbox's protected paths. Checking actual
    /// directory contents requires a separate preflight inside the guest.
    pub fn validate(&self, protected_paths: &[String]) -> Result<PublicVolumeId, VolumeApiError> {
        let volume_id = self.volume_id.ok_or(VolumeApiError::MissingVolumeId)?;
        if !self.path.starts_with('/')
            || self.path.split('/').any(|part| part == "..")
            || validate_guest_path_input(&self.path).is_err()
        {
            return Err(VolumeApiError::PathInvalid);
        }
        if protected_paths
            .iter()
            .any(|protected| mount_paths_overlap(&self.path, protected))
        {
            return Err(VolumeApiError::PathReserved);
        }
        if let Some(subpath) = self.subpath.as_deref() {
            VolumeSubpath::parse(subpath).map_err(|_| VolumeApiError::SubpathInvalid)?;
        }
        Ok(volume_id)
    }
}

/// One mounted or reserved target in the volume's sandbox.
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PublicVolumeAttachment {
    #[cfg_attr(
        feature = "schema",
        schemars(schema_with = "crate::schema::public_sandbox_id")
    )]
    pub sandbox_id: PublicSandboxId,
    pub path: String,
    /// Null when the whole volume is mounted.
    pub subpath: Option<String>,
    pub access: PublicVolumeAccess,
    /// The mount's operation; poll it while the volume is `attaching`.
    #[cfg_attr(
        feature = "schema",
        schemars(schema_with = "crate::schema::operation_id")
    )]
    pub operation_id: OperationId,
}

#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq)]
pub struct PublicVolume {
    #[cfg_attr(
        feature = "schema",
        schemars(schema_with = "crate::schema::public_volume_id")
    )]
    pub id: PublicVolumeId,
    pub tenant_id: String,
    /// Unverified user from the sandbox owner header at creation, never an authorization input.
    pub created_by: Option<String>,
    pub limit_mib: u64,
    pub lifetime: VolumeLifetime,
    pub state: VolumeState,
    /// Why the volume is `failed_bound`; null in every other state. The
    /// failed mount operation keeps the same reason.
    pub failure_reason: Option<PublicVolumeFailureReason>,
    #[cfg_attr(feature = "serde", serde(with = "time::serde::rfc3339"))]
    #[cfg_attr(feature = "schema", schemars(schema_with = "crate::schema::date_time"))]
    pub created_at: time::OffsetDateTime,
    /// Includes the pending target, if any. All targets share one sandbox.
    pub attachments: Vec<PublicVolumeAttachment>,
    /// The last accepted mount, even if it failed and released its target.
    #[cfg_attr(feature = "schema", schemars(schema_with = "optional_operation_id"))]
    pub latest_operation_id: Option<OperationId>,
}

#[cfg(feature = "schema")]
fn optional_operation_id(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
    schemars::json_schema!({
        "anyOf": [crate::schema::operation_id(generator), { "type": "null" }]
    })
}

/// The `terminal_error` of a failed [`ATTACH_VOLUME_OPERATION_KIND`]
/// operation, whose `terminal_error_code` is `operation_failed`.
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq)]
pub struct VolumeAttachTerminalError {
    pub failure_reason: PublicVolumeFailureReason,
    pub message: String,
}

impl VolumeAttachTerminalError {
    /// The terminal error for a mount at `path` that failed for `reason`.
    pub fn new(reason: VolumeFailureReason, path: &str) -> Self {
        let message = match reason {
            VolumeFailureReason::PathNotEmpty => {
                "The target exists and is not an empty directory.".to_string()
            }
            VolumeFailureReason::DeviceAttachFailed => {
                "Could not connect the volume to the sandbox.".to_string()
            }
            VolumeFailureReason::MountFailed => format!("Could not mount the volume at {path}."),
            VolumeFailureReason::AttachOutcomeUnknown => {
                "Could not confirm whether the volume was attached.".to_string()
            }
        };
        Self {
            failure_reason: reason.into(),
            message,
        }
    }

    /// The code a failed operation carries next to this error.
    pub const fn terminal_error_code() -> PublicErrorCode {
        PublicErrorCode::OperationFailed
    }
}

/// A synchronous admission boundary, independent of the backing policy implementation.
pub mod policy {
    use super::{PublicSandboxId, PublicVolumeAccess, PublicVolumeId};

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub struct Subject<'a> {
        pub tenant_id: &'a str,
        pub sandbox_id: PublicSandboxId,
        /// Always absent in v1. Creator attribution is not verified identity.
        pub verified_principal: Option<&'a str>,
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub enum Action {
        Mount { access: PublicVolumeAccess },
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub struct Resource<'a> {
        pub volume_id: PublicVolumeId,
        pub path: &'a str,
        pub subpath: Option<&'a str>,
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub enum Context {
        SandboxCreate,
        LiveMount,
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub enum Outcome {
        Allow,
        Deny,
        AskUser,
    }

    #[derive(Clone, Debug, Eq, PartialEq)]
    pub struct Decision {
        pub outcome: Outcome,
        pub rule_id: Option<String>,
        pub policy_version: String,
    }

    #[derive(Debug, thiserror::Error)]
    #[error("Volume policy evaluation unavailable.")]
    pub struct EvaluationError;

    pub trait Evaluator: Send + Sync {
        /// Evaluate locally without I/O or side effects. A failure is not a grant.
        fn evaluate(
            &self,
            subject: Subject<'_>,
            action: Action,
            resource: Resource<'_>,
            context: Context,
        ) -> Result<Decision, EvaluationError>;
    }

    #[derive(Debug, Default)]
    pub struct NoRules;

    impl Evaluator for NoRules {
        fn evaluate(
            &self,
            _: Subject<'_>,
            _: Action,
            _: Resource<'_>,
            _: Context,
        ) -> Result<Decision, EvaluationError> {
            Ok(Decision {
                outcome: Outcome::Allow,
                rule_id: None,
                policy_version: "none".into(),
            })
        }
    }
}

/// A volume request refused before any operation starts.
///
/// Each case answers with an existing [`PublicErrorCode`]; clients branch on
/// the code and, where several cases share one, the `reason` detail. The HTTP
/// status and `retryable` come from the API's error contract, except
/// [`Self::MissingVolumeId`], which answers 422 like the body decoder.
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum VolumeApiError {
    #[error("Size must be positive.")]
    InvalidSize,
    #[error("Path must be absolute.")]
    PathInvalid,
    #[error("Path is protected.")]
    PathReserved,
    #[error("Subpath must be relative, without `..`.")]
    SubpathInvalid,
    #[error("Path overlaps another mount.")]
    PathOverlap,
    #[error("Missing volume_id.")]
    MissingVolumeId,
    /// A missing, expired or inaccessible volume or sandbox: indistinguishable
    /// on purpose.
    #[error("Resource not found.")]
    NotFound,
    #[error("Volume is already reserved or attached.")]
    VolumeInUse,
    #[error("Sandbox is not running.")]
    SandboxNotRunning,
    #[error("Key reused with different input.")]
    IdempotencyConflict,
    #[error("Runtime does not support live mounts.")]
    LiveAttachUnsupported,
    #[error("Storage temporarily unavailable.")]
    StorageUnavailable,
    #[error("Volume mount denied by policy.")]
    PolicyDenied {
        rule_id: Option<String>,
        policy_version: String,
    },
    #[error("Volume mount requires approval.")]
    ApprovalRequired {
        rule_id: Option<String>,
        policy_version: String,
    },
    #[error("Volume policy temporarily unavailable.")]
    PolicyUnavailable,
}

impl VolumeApiError {
    pub fn all() -> Vec<Self> {
        vec![
            Self::InvalidSize,
            Self::PathInvalid,
            Self::PathReserved,
            Self::SubpathInvalid,
            Self::PathOverlap,
            Self::MissingVolumeId,
            Self::NotFound,
            Self::VolumeInUse,
            Self::SandboxNotRunning,
            Self::IdempotencyConflict,
            Self::LiveAttachUnsupported,
            Self::StorageUnavailable,
            Self::PolicyDenied {
                rule_id: None,
                policy_version: "none".into(),
            },
            Self::ApprovalRequired {
                rule_id: None,
                policy_version: "none".into(),
            },
            Self::PolicyUnavailable,
        ]
    }

    pub const fn code(&self) -> PublicErrorCode {
        match self {
            Self::InvalidSize
            | Self::PathInvalid
            | Self::PathReserved
            | Self::SubpathInvalid
            | Self::PathOverlap
            | Self::MissingVolumeId => PublicErrorCode::InvalidRequest,
            Self::NotFound => PublicErrorCode::NotFound,
            Self::VolumeInUse | Self::SandboxNotRunning => PublicErrorCode::Conflict,
            Self::IdempotencyConflict => PublicErrorCode::IdempotencyConflict,
            Self::LiveAttachUnsupported => PublicErrorCode::FailedPrecondition,
            Self::PolicyDenied { .. } | Self::ApprovalRequired { .. } => PublicErrorCode::Forbidden,
            Self::StorageUnavailable | Self::PolicyUnavailable => {
                PublicErrorCode::ServiceUnavailable
            }
        }
    }

    /// The value of the `reason` detail, when the case carries one.
    pub const fn reason(&self) -> Option<&'static str> {
        match self {
            Self::PathInvalid => Some(INVALID_REQUEST_REASON_VOLUME_PATH_INVALID),
            Self::PathReserved => Some(INVALID_REQUEST_REASON_VOLUME_PATH_RESERVED),
            Self::SubpathInvalid => Some(INVALID_REQUEST_REASON_VOLUME_SUBPATH_INVALID),
            Self::PathOverlap => Some(INVALID_REQUEST_REASON_VOLUME_PATH_OVERLAP),
            Self::VolumeInUse => Some(CONFLICT_REASON_VOLUME_IN_USE),
            Self::SandboxNotRunning => Some(CONFLICT_REASON_SANDBOX_NOT_RUNNING),
            Self::LiveAttachUnsupported => Some(FAILED_PRECONDITION_REASON_LIVE_ATTACH_UNSUPPORTED),
            Self::InvalidSize
            | Self::MissingVolumeId
            | Self::NotFound
            | Self::IdempotencyConflict
            | Self::StorageUnavailable
            | Self::PolicyUnavailable => None,
            Self::PolicyDenied { .. } => Some("volume_policy_denied"),
            Self::ApprovalRequired { .. } => Some("volume_approval_required"),
        }
    }

    pub fn details(&self) -> Vec<PublicErrorDetail> {
        let mut details = Vec::new();
        let mut push = |key: &str, value: Option<&str>| {
            if let Some(value) = value {
                details.push(PublicErrorDetail {
                    key: key.to_owned(),
                    value: value.to_owned(),
                });
            }
        };
        push(CONFLICT_REASON_DETAIL_KEY, self.reason());
        if let Self::PolicyDenied {
            rule_id,
            policy_version,
        }
        | Self::ApprovalRequired {
            rule_id,
            policy_version,
        } = self
        {
            push("rule_id", rule_id.as_deref());
            push("policy_version", Some(policy_version));
        }
        details
    }
}

/// Whether two mount paths in one sandbox overlap: they are the same path,
/// or one is inside the other. Compares whole components, so `/data` and
/// `/database` do not overlap. It skips empty and `.` components, so
/// repeated slashes, trailing slashes and `/./data` name the same path.
/// It does not handle `..` or relative paths: route validation must reject
/// those before this is called.
pub fn mount_paths_overlap(left: &str, right: &str) -> bool {
    let left = left.split('/').filter(|part| !matches!(*part, "" | "."));
    let right = right.split('/').filter(|part| !matches!(*part, "" | "."));
    left.zip(right).all(|(left, right)| left == right)
}

/// The volume API surface, as the routes will call it. `tenant_id` is the
/// authenticated caller's tenant; a volume or sandbox of another tenant
/// answers [`VolumeApiError::NotFound`].
pub trait VolumeApi {
    /// `POST /v1/volumes`. Pass the unverified sandbox owner header user
    /// separately from the request body and authenticated tenant.
    fn create_volume(
        &self,
        tenant_id: &str,
        owner_header_user: Option<&str>,
        idempotency_key: &IdempotencyKey,
        request: CreateVolumeRequest,
    ) -> impl Future<Output = Result<PublicVolume, VolumeApiError>> + Send;

    /// `GET /v1/volumes/{volume_id}`.
    fn get_volume(
        &self,
        tenant_id: &str,
        volume_id: PublicVolumeId,
    ) -> impl Future<Output = Result<PublicVolume, VolumeApiError>> + Send;

    /// `DELETE /v1/volumes/{volume_id}`, for an `available` volume.
    fn delete_volume(
        &self,
        tenant_id: &str,
        volume_id: PublicVolumeId,
    ) -> impl Future<Output = Result<(), VolumeApiError>> + Send;

    /// `POST /v1/sandboxes/{sandbox_id}/mounts`: reserves the volume for the
    /// sandbox and starts the mount operation.
    fn mount_volume(
        &self,
        tenant_id: &str,
        idempotency_key: &IdempotencyKey,
        sandbox_id: PublicSandboxId,
        request: MountVolumeRequest,
    ) -> impl Future<Output = Result<SandboxOperationResponse, VolumeApiError>> + Send;
}

#[cfg(all(feature = "serde", any(test, feature = "test-support")))]
pub mod fake;

#[cfg(test)]
mod tests;
