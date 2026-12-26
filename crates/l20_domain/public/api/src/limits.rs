//! Bounds on native sandbox create and update input.
//!
//! The handlers call [`validate_create_request`] and
//! [`validate_update_request`] before admitting an operation, and the
//! published `CreateSandboxRequest` schema reads the same constants, so the
//! two cannot disagree about what is accepted. ECW's create checks its
//! resource override with [`validate_resources`].
//!
//! A deployment may lower the memory bound with [`ResourceLimits`]; the
//! published schema keeps the fixed bound, and a rejection names the
//! deployment's.

use std::collections::BTreeMap;
use std::fmt;

use pplx_space_guest_process::{
    MAX_ENV_ENTRIES, MAX_ENV_KEY_BYTES, MAX_ENV_TOTAL_BYTES, MAX_ENV_VALUE_BYTES,
    MAX_GUEST_PATH_BYTES, MAX_MESSAGE_BYTES, MAX_WRITE_BATCH_ENTRIES,
};
use pplx_space_sandbox_model::sandbox_storage::MAX_SANDBOX_ROOTFS_BYTES;

use crate::{
    CreateSandboxRequest, PublicSandboxMetadata, PublicSandboxMetadataValue, SandboxResources,
    UpdateSandboxRequest,
};

/// Maximum UTF-8 byte length of a sandbox name.
pub const MAX_SANDBOX_NAME_BYTES: usize = 256;
/// Maximum number of metadata entries on one sandbox.
pub const MAX_METADATA_ENTRIES: usize = 64;
/// Maximum UTF-8 byte length of one metadata key.
pub const MAX_METADATA_KEY_BYTES: usize = 128;
/// Maximum UTF-8 byte length of one string metadata value.
pub const MAX_METADATA_VALUE_BYTES: usize = 1024;
/// Maximum combined UTF-8 byte length of all metadata keys and string values.
pub const MAX_METADATA_TOTAL_BYTES: usize = 16 * 1024;

/// Smallest vCPU count a sandbox can request.
pub const MIN_SANDBOX_VCPU: u32 = 1;
/// Largest vCPU count a sandbox can request. Mirrors Firecracker's vCPU
/// limit, which nothing else in SPACE checks before the VM is configured.
pub const MAX_SANDBOX_VCPU: u32 = 32;
/// Smallest guest memory a sandbox can request: the smallest memory a template
/// base snapshot is taken with.
pub const MIN_SANDBOX_MEMORY_MIB: u32 = pplx_space_snapshot_model::MIN_BASE_SNAPSHOT_MEMORY_MIB;
/// Largest guest memory any deployment admits: 2 GiB for each of
/// [`MAX_SANDBOX_VCPU`] vCPUs. This is not a node's guest maximum: a node
/// gives the guest the smaller of the request and its own configured maximum
/// (`sandbox_cgroup_memory_mib` less headroom). A deployment whose nodes
/// allow less sets [`ResourceLimits::with_max_memory_mib`] to that maximum so
/// a larger request is rejected instead of silently getting less memory.
pub const MAX_SANDBOX_MEMORY_MIB: u32 = 2 * 1024 * MAX_SANDBOX_VCPU;
/// Smallest writable disk a sandbox can request. The template's own rootfs is
/// the real floor, which the node enforces when it prepares the sandbox.
pub const MIN_SANDBOX_DISK_MIB: u32 = 1;
/// Largest writable disk a sandbox can request.
pub const MAX_SANDBOX_DISK_MIB: u32 = (MAX_SANDBOX_ROOTFS_BYTES / (1024 * 1024)) as u32;

/// Largest volume a native create request can ask for (512 GiB).
pub const MAX_VOLUME_MIB: u64 = 512 * 1024;

/// The most volumes one sandbox holds mounted at a time. This is the only
/// place that holds the number. It is not a cap on the mount paths of one
/// volume.
pub const MAX_VOLUME_MOUNTS_PER_SANDBOX: u16 = 8;

/// Maximum UTF-8 byte length of the `host_path` of a local mount source.
pub const MAX_MOUNT_HOST_PATH_BYTES: usize = 4096;
/// Maximum UTF-8 byte length of the `bucket` of an object store mount source.
pub const MAX_MOUNT_BUCKET_BYTES: usize = 63;
/// Maximum UTF-8 byte length of the `prefix` of an object store mount source.
pub const MAX_MOUNT_PREFIX_BYTES: usize = 1024;
/// Maximum UTF-8 byte length of the `credential_reference_id` of an object
/// store mount source.
pub const MAX_MOUNT_CREDENTIAL_REFERENCE_ID_BYTES: usize = 64;

/// Maximum byte length of a native `Idempotency-Key` header, which the API
/// checks with `IdempotencyKey::parse_header`.
pub const MAX_IDEMPOTENCY_KEY_BYTES: usize =
    pplx_space_guest_process::MAX_IDEMPOTENCY_KEY_HEADER_BYTES;

/// How long a file route's key binding lasts after its last use. It outlasts
/// the sandbox's own replay of a completed operation.
pub const KEY_BINDING_TTL_MINUTES: i32 = 10;

/// Largest decoded file payload accepted by one `files:write`.
pub const MAX_FILE_WRITE_BYTES: usize = 16 * 1024 * 1024;
/// The request body limit for `files:write`: the base64 of the largest payload
/// it accepts, plus 64 KiB for the path and the other fields, plus 1/32 more
/// for encoders that escape `/` as `\/`. Unescaped JSON of any accepted
/// payload fits. Escaped JSON fits while at most one base64 character in 32
/// is a `/`, twice the rate in uniformly distributed data; a payload near the
/// limit whose encoding is mostly `/` (long runs of 0xff bytes) can exceed it,
/// and such a client must send it unescaped or split it. Without this limit
/// the framework's 2 MiB default would cap a single write at about 1.5 MiB.
/// `files:write_batch` is sized separately below: it is one gRPC message,
/// which every hop caps at 4 MiB.
const MAX_FILE_WRITE_BASE64_CHARS: usize = MAX_FILE_WRITE_BYTES.div_ceil(3) * 4;
pub const WRITE_FILE_BODY_LIMIT_BYTES: usize =
    MAX_FILE_WRITE_BASE64_CHARS + MAX_FILE_WRITE_BASE64_CHARS / 32 + 64 * 1024;
/// Total decoded data plus path bytes accepted by one `files:write_batch`.
///
/// Unlike `files:write`, a batch is forwarded as a single unary gRPC message,
/// and the hops behind this API decode at most 4 MiB per message. Capping the
/// batch at 3 MiB leaves room for protobuf framing and request metadata, so an
/// accepted batch is not rejected downstream for size. It also bounds API
/// memory per batch request to a few copies of this cap.
pub const MAX_FILE_WRITE_BATCH_BYTES: usize = 3 * 1024 * 1024;
// A batch must fit one 4 MiB downstream message with room for framing.
const _: () = assert!(MAX_FILE_WRITE_BATCH_BYTES <= MAX_MESSAGE_BYTES - 512 * 1024);
/// Per-entry JSON allowance in a batch: one path escaped at worst two bytes per
/// input byte (quote and backslash) plus field names and punctuation. Paths
/// count toward `MAX_FILE_WRITE_BATCH_BYTES`, so heavier escaping only matters
/// for paths far shorter than the limit.
const FILE_WRITE_BATCH_ENTRY_JSON_OVERHEAD_BYTES: usize = 2 * MAX_GUEST_PATH_BYTES + 256;
/// The request body limit for `files:write_batch`: the base64 of the batch
/// cap plus 1/32 for `\/` escaping, per-entry JSON overhead for the maximum
/// entry count, and 64 KiB for the remaining fields. Without it the
/// framework's 2 MiB default would cap a batch at about 1.5 MiB of data.
const MAX_FILE_WRITE_BATCH_BASE64_CHARS: usize = MAX_FILE_WRITE_BATCH_BYTES.div_ceil(3) * 4;
pub const WRITE_FILE_BATCH_BODY_LIMIT_BYTES: usize = MAX_FILE_WRITE_BATCH_BASE64_CHARS
    + MAX_FILE_WRITE_BATCH_BASE64_CHARS / 32
    + MAX_WRITE_BATCH_ENTRIES * FILE_WRITE_BATCH_ENTRY_JSON_OVERHEAD_BYTES
    + 64 * 1024;

/// The bounds on requested resources that a deployment configures. The
/// default is the fixed bounds in this module.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ResourceLimits {
    max_memory_mib: u32,
}

impl ResourceLimits {
    /// Limits admitting at most `max_memory_mib` of guest memory, or
    /// [`MAX_SANDBOX_MEMORY_MIB`] when that is smaller. `None` when it is
    /// below [`MIN_SANDBOX_MEMORY_MIB`], which would admit no memory size.
    pub const fn with_max_memory_mib(max_memory_mib: u32) -> Option<Self> {
        if max_memory_mib < MIN_SANDBOX_MEMORY_MIB {
            return None;
        }
        let max_memory_mib = if max_memory_mib < MAX_SANDBOX_MEMORY_MIB {
            max_memory_mib
        } else {
            MAX_SANDBOX_MEMORY_MIB
        };
        Some(Self { max_memory_mib })
    }

    /// The largest guest memory these limits admit.
    pub const fn max_memory_mib(self) -> u32 {
        self.max_memory_mib
    }
}

impl Default for ResourceLimits {
    fn default() -> Self {
        Self {
            max_memory_mib: MAX_SANDBOX_MEMORY_MIB,
        }
    }
}

/// Why an `Idempotency-Key` header value was rejected.
pub use pplx_space_guest_process::IdempotencyKeyHeaderError as IdempotencyKeyError;

/// Checks a native `Idempotency-Key` header value with
/// `IdempotencyKey::parse_header`: 1 to [`MAX_IDEMPOTENCY_KEY_BYTES`] bytes of
/// printable ASCII, space or tab.
#[deprecated(note = "use `pplx_space_public_api::IdempotencyKey::parse_header`")]
pub fn validate_idempotency_key(value: &[u8]) -> Result<&str, IdempotencyKeyError> {
    pplx_space_guest_process::IdempotencyKey::parse_header(value)?;
    std::str::from_utf8(value).map_err(|_| IdempotencyKeyError::InvalidEncoding)
}

/// A request field these limits cover, named as in the request body.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RequestField {
    Name,
    Env,
    Metadata,
    Vcpu,
    MemoryMib,
    DiskMib,
}

impl RequestField {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Name => "name",
            Self::Env => "env",
            Self::Metadata => "metadata",
            Self::Vcpu => "resources.vcpu",
            Self::MemoryMib => "resources.memory_mib",
            Self::DiskMib => "resources.disk_mib",
        }
    }
}

impl fmt::Display for RequestField {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Why a create or update request was rejected. Messages never echo the
/// rejected value, which may be large.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum RequestLimitError {
    #[error("{field} must not contain NUL")]
    ContainsNul { field: RequestField },
    #[error("{field} exceeds {max_bytes} bytes")]
    TooLong {
        field: RequestField,
        max_bytes: usize,
    },
    #[error("{field} has more than {max_entries} entries")]
    TooManyEntries {
        field: RequestField,
        max_entries: usize,
    },
    #[error("a {field} key exceeds {max_bytes} bytes")]
    KeyTooLong {
        field: RequestField,
        max_bytes: usize,
    },
    #[error("a {field} value exceeds {max_bytes} bytes")]
    ValueTooLong {
        field: RequestField,
        max_bytes: usize,
    },
    #[error("{field} keys and values exceed {max_bytes} bytes in total")]
    TotalTooLarge {
        field: RequestField,
        max_bytes: usize,
    },
    #[error("{field} must be between {min} and {max}")]
    OutOfRange {
        field: RequestField,
        min: u32,
        max: u32,
    },
}

impl RequestLimitError {
    pub const fn field(&self) -> RequestField {
        match *self {
            Self::ContainsNul { field }
            | Self::TooLong { field, .. }
            | Self::TooManyEntries { field, .. }
            | Self::KeyTooLong { field, .. }
            | Self::ValueTooLong { field, .. }
            | Self::TotalTooLarge { field, .. }
            | Self::OutOfRange { field, .. } => field,
        }
    }
}

/// Checks a native create request against the limits in this module and the
/// deployment's `resource_limits`.
pub fn validate_create_request(
    request: &CreateSandboxRequest,
    resource_limits: ResourceLimits,
) -> Result<(), RequestLimitError> {
    if let Some(name) = &request.name {
        validate_text(RequestField::Name, name, MAX_SANDBOX_NAME_BYTES)?;
    }
    validate_env(&request.env)?;
    validate_metadata(&request.metadata)?;
    if let Some(resources) = &request.resources {
        validate_resources(resources, resource_limits)?;
    }
    Ok(())
}

/// Checks a native update request against the limits in this module and the
/// deployment's `resource_limits`.
pub fn validate_update_request(
    request: &UpdateSandboxRequest,
    resource_limits: ResourceLimits,
) -> Result<(), RequestLimitError> {
    if let Some(metadata) = &request.metadata {
        validate_metadata(metadata)?;
    }
    if let Some(resources) = &request.resources {
        validate_resources(resources, resource_limits)?;
    }
    Ok(())
}

/// Checks requested vCPU, memory and disk against the limits in this module
/// and the deployment's `resource_limits`.
pub fn validate_resources(
    resources: &SandboxResources,
    resource_limits: ResourceLimits,
) -> Result<(), RequestLimitError> {
    for (field, value, min, max) in [
        (
            RequestField::Vcpu,
            resources.vcpu,
            MIN_SANDBOX_VCPU,
            MAX_SANDBOX_VCPU,
        ),
        (
            RequestField::MemoryMib,
            resources.memory_mib,
            MIN_SANDBOX_MEMORY_MIB,
            resource_limits.max_memory_mib(),
        ),
        (
            RequestField::DiskMib,
            resources.disk_mib,
            MIN_SANDBOX_DISK_MIB,
            MAX_SANDBOX_DISK_MIB,
        ),
    ] {
        if value.is_some_and(|value| !(min..=max).contains(&value)) {
            return Err(RequestLimitError::OutOfRange { field, min, max });
        }
    }
    Ok(())
}

fn validate_env(env: &BTreeMap<String, String>) -> Result<(), RequestLimitError> {
    validate_map(
        RequestField::Env,
        env.iter().map(|(key, value)| (key, Some(value.as_str()))),
        MapLimits {
            entries: MAX_ENV_ENTRIES,
            key_bytes: MAX_ENV_KEY_BYTES,
            value_bytes: MAX_ENV_VALUE_BYTES,
            total_bytes: MAX_ENV_TOTAL_BYTES,
        },
    )
}

fn validate_metadata(metadata: &PublicSandboxMetadata) -> Result<(), RequestLimitError> {
    validate_map(
        RequestField::Metadata,
        metadata.iter().map(|(key, value)| {
            let value = match value {
                PublicSandboxMetadataValue::String(value) => Some(value.as_str()),
                PublicSandboxMetadataValue::Number(_) | PublicSandboxMetadataValue::Bool(_) => None,
            };
            (key, value)
        }),
        MapLimits {
            entries: MAX_METADATA_ENTRIES,
            key_bytes: MAX_METADATA_KEY_BYTES,
            value_bytes: MAX_METADATA_VALUE_BYTES,
            total_bytes: MAX_METADATA_TOTAL_BYTES,
        },
    )
}

struct MapLimits {
    entries: usize,
    key_bytes: usize,
    value_bytes: usize,
    total_bytes: usize,
}

/// Checks a string-keyed map whose values are strings or, for metadata,
/// numbers and booleans (`None`), which only count towards the entry limit.
fn validate_map<'a>(
    field: RequestField,
    entries: impl ExactSizeIterator<Item = (&'a String, Option<&'a str>)>,
    limits: MapLimits,
) -> Result<(), RequestLimitError> {
    if entries.len() > limits.entries {
        return Err(RequestLimitError::TooManyEntries {
            field,
            max_entries: limits.entries,
        });
    }
    let mut total_bytes = 0_usize;
    for (key, value) in entries {
        if key.len() > limits.key_bytes {
            return Err(RequestLimitError::KeyTooLong {
                field,
                max_bytes: limits.key_bytes,
            });
        }
        let value = value.unwrap_or_default();
        if value.len() > limits.value_bytes {
            return Err(RequestLimitError::ValueTooLong {
                field,
                max_bytes: limits.value_bytes,
            });
        }
        if key.contains('\0') || value.contains('\0') {
            return Err(RequestLimitError::ContainsNul { field });
        }
        total_bytes += key.len() + value.len();
    }
    if total_bytes > limits.total_bytes {
        return Err(RequestLimitError::TotalTooLarge {
            field,
            max_bytes: limits.total_bytes,
        });
    }
    Ok(())
}

fn validate_text(
    field: RequestField,
    value: &str,
    max_bytes: usize,
) -> Result<(), RequestLimitError> {
    if value.len() > max_bytes {
        return Err(RequestLimitError::TooLong { field, max_bytes });
    }
    if value.contains('\0') {
        return Err(RequestLimitError::ContainsNul { field });
    }
    Ok(())
}

#[cfg(test)]
mod tests;
