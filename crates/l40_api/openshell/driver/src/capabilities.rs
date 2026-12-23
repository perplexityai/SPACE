//! Capability handshake and protocol negotiation for the SPACE compute driver.
//!
//! SPACE enforces network policy on the host with an unchanged Firecracker
//! guest:
//! - No OpenShell supervisor runs inside the guest (`driver_reports_runtime_readiness = true`,
//!   `supports_sandbox_authentication = false`).
//! - Network egress policy is enforced per sandbox, not per guest binary.
//! - Optional upstream capabilities not implemented by this driver yet
//!   (gateway-minted launch authentication, supervisor isolation-backend route
//!   staging, supervisor-mediated suspend/resume, and stopped-sandbox
//!   configuration updates) are not advertised and are rejected if required by
//!   the gateway.

use std::collections::BTreeSet;

use pplx_space_openshell_protocol::COMPUTE_CONTRACT_CAPABILITY;
use pplx_space_openshell_protocol::openshell::compute::v1::{
    GetCapabilitiesResponse, ResourceCapabilities,
};
use pplx_space_openshell_protocol::openshell::extension::v1::{PeerMetadata, ProtocolVersion};

use crate::config::DriverConfig;

/// Driver name registered in `gateway.toml` (`compute_driver = "space"`).
pub const DRIVER_NAME: &str = "space";

/// Stable implementation identity reported in `PeerMetadata`.
pub const IMPLEMENTATION_NAME: &str = "perplexity/space";

/// Compute extension protocol major version supported by this driver.
///
/// Kept as `u32` (not semver) to mirror the wire `ProtocolVersion { major, minor }`
/// message, which has no patch component.
pub const PROTOCOL_MAJOR: u32 = 1;

/// Compute extension protocol minor version supported by this driver.
///
/// Kept as `u32` (not semver) to mirror the wire `ProtocolVersion { major, minor }`
/// message, which has no patch component.
pub const PROTOCOL_MINOR: u32 = 0;

/// Maximum number of capability identifiers allowed per `PeerMetadata` list,
/// matching upstream OpenShell v0.1.13 (`extension_protocol::MAX_CAPABILITIES`).
pub const MAX_CAPABILITIES: usize = 128;

/// Maximum UTF-8 byte length of a single capability identifier, matching
/// upstream OpenShell v0.1.13 (`extension_protocol::MAX_CAPABILITY_BYTES`).
pub const MAX_CAPABILITY_BYTES: usize = 128;

/// Namespaced capability declaring that SPACE runs an unchanged guest with no
/// OpenShell supervisor inside the microVM.
///
/// Upstream OpenShell v0.1.13 (`extension_protocol::valid_capability`) requires
/// every capability identifier to start with `openshell.` and use only
/// lowercase ASCII letters, digits, hyphens, and at least three dot-separated
/// segments.
pub const CAP_NO_GUEST_SUPERVISOR: &str = "openshell.space.no-guest-supervisor";

/// Namespaced capability declaring that SPACE enforces one network policy per
/// sandbox rather than per-program rules inside the guest.
pub const CAP_SANDBOX_WIDE_NETWORK_POLICY: &str = "openshell.space.sandbox-wide-network-policy";

/// Optional upstream OpenShell compute capabilities not implemented by this
/// driver yet and therefore not advertised:
/// - `openshell.compute.launch-authentication`: for drivers that require
///   gateway-minted launch credentials split between the host supervisor and
///   workload runtime; SPACE runs no in-guest supervisor.
/// - `openshell.compute.isolation-backend`: stages operator-selected external
///   isolation routes and launch coordinates for the stock in-guest supervisor;
///   SPACE isolates workloads in Firecracker microVMs without that supervisor.
/// - `openshell.compute.suspend-resume`: implements `SuspendSandbox` and resume
///   via `StartSandbox`, where the v0.1.13 contract has the in-guest supervisor
///   call `IsolationBackend.SuspendBoundary` / `ResumeBoundary`; SPACE has
///   native VM suspend/restore, but this driver does not implement the
///   OpenShell suspend/resume RPC contract yet.
/// - `openshell.compute.update-sandbox-configuration`: optional separate
///   `ComputeDriverConfigurationUpdates` gRPC service for stopped-sandbox
///   configuration updates, not implemented by this driver yet.
pub const UNIMPLEMENTED_CAPABILITIES: &[&str] = &[
    "openshell.compute.launch-authentication",
    "openshell.compute.isolation-backend",
    "openshell.compute.suspend-resume",
    "openshell.compute.update-sandbox-configuration",
];

/// Errors returned when gateway metadata fails compute protocol negotiation.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum HandshakeError {
    #[error("gateway did not provide protocol metadata")]
    MissingGatewayMetadata,
    #[error("gateway metadata is missing protocol_version")]
    MissingProtocolVersion,
    #[error(
        "gateway protocol_version major {actual} is incompatible with supported major {expected}"
    )]
    IncompatibleMajorVersion { expected: u32, actual: u32 },
    #[error("gateway {field} contains {count} entries, exceeding maximum of {max}")]
    TooManyCapabilities {
        field: &'static str,
        count: usize,
        max: usize,
    },
    #[error("gateway {field} contains malformed capability identifier {capability:?}")]
    MalformedCapability {
        field: &'static str,
        capability: String,
    },
    #[error("gateway {field} contains duplicate capability identifier {capability:?}")]
    DuplicateCapability {
        field: &'static str,
        capability: String,
    },
    #[error("driver does not support gateway-required capability {0:?}")]
    UnsupportedGatewayRequirement(String),
    #[error("gateway does not support driver-required capability {0:?}")]
    MissingDriverRequirement(String),
}

/// Builds the SPACE driver's `PeerMetadata` advertised during `GetCapabilities`.
///
/// Like upstream `extension_protocol::extension_metadata`, it both supports
/// and requires the compute contract, so a peer that does not speak the
/// contract is rejected.
#[must_use]
pub fn driver_peer_metadata() -> PeerMetadata {
    PeerMetadata {
        protocol_version: Some(ProtocolVersion {
            major: PROTOCOL_MAJOR,
            minor: PROTOCOL_MINOR,
        }),
        implementation_name: IMPLEMENTATION_NAME.to_owned(),
        implementation_version: env!("CARGO_PKG_VERSION").to_owned(),
        supported_capabilities: vec![
            COMPUTE_CONTRACT_CAPABILITY.to_owned(),
            CAP_NO_GUEST_SUPERVISOR.to_owned(),
            CAP_SANDBOX_WIDE_NETWORK_POLICY.to_owned(),
        ],
        required_capabilities: vec![COMPUTE_CONTRACT_CAPABILITY.to_owned()],
    }
}

/// Builds the default `v1:` resource admission policy required by upstream
/// OpenShell v0.1.13 gateways before activating an external compute driver.
#[must_use]
pub fn default_resource_admission_policy() -> String {
    let payload = serde_json::json!({
        "allow_driver_config": false,
        "resource_admission": {
            "enabled": true,
            "required_labels": {
                "openshell.ai/sandbox-attachable": "true",
                "openshell.ai/sandbox-attachable-workspace": "${workspace}"
            }
        }
    });
    format!("v1:{payload}")
}

/// Builds the complete `GetCapabilitiesResponse` for SPACE.
#[must_use]
pub fn build_capabilities_response(config: &DriverConfig) -> GetCapabilitiesResponse {
    GetCapabilitiesResponse {
        driver_name: DRIVER_NAME.to_owned(),
        driver_version: env!("CARGO_PKG_VERSION").to_owned(),
        default_image: config.default_image.clone(),
        gateway_manages_lifecycle: config.gateway_manages_lifecycle,
        supports_sandbox_authentication: false,
        driver_reports_runtime_readiness: true,
        resource_capabilities: Some(ResourceCapabilities::default()),
        rootfs_tar_staging_dir: String::new(),
        rootfs_tar_max_bytes: 0,
        extension: Some(driver_peer_metadata()),
        resource_admission_policy: default_resource_admission_policy(),
    }
}

/// Validates incoming gateway `PeerMetadata` against the SPACE driver's
/// protocol version and supported capabilities.
///
/// Mirrors upstream OpenShell v0.1.13 `extension_protocol::validate_gateway_metadata`:
/// rejects absent gateway metadata, a missing `protocol_version`, an
/// incompatible major version, malformed or duplicate capability identifiers,
/// capability lists exceeding [`MAX_CAPABILITIES`], and unmet capability
/// requirements in either direction. A same-major peer with a different minor
/// version is accepted.
pub fn validate_gateway_metadata(
    gateway: Option<&PeerMetadata>,
    driver: &PeerMetadata,
) -> Result<(), HandshakeError> {
    let gateway = gateway.ok_or(HandshakeError::MissingGatewayMetadata)?;

    let version = gateway
        .protocol_version
        .as_ref()
        .ok_or(HandshakeError::MissingProtocolVersion)?;
    let expected_major = driver
        .protocol_version
        .as_ref()
        .map_or(PROTOCOL_MAJOR, |v| v.major);
    if version.major != expected_major {
        return Err(HandshakeError::IncompatibleMajorVersion {
            expected: expected_major,
            actual: version.major,
        });
    }

    let gateway_supported =
        normalize_capabilities("supported_capabilities", &gateway.supported_capabilities)?;
    let gateway_required =
        normalize_capabilities("required_capabilities", &gateway.required_capabilities)?;

    for required in gateway_required {
        if !driver
            .supported_capabilities
            .iter()
            .any(|cap| cap == required)
        {
            return Err(HandshakeError::UnsupportedGatewayRequirement(
                required.to_owned(),
            ));
        }
    }

    for required in &driver.required_capabilities {
        if !gateway_supported.contains(required.as_str()) {
            return Err(HandshakeError::MissingDriverRequirement(required.clone()));
        }
    }

    Ok(())
}

fn normalize_capabilities<'a>(
    field: &'static str,
    capabilities: &'a [String],
) -> Result<BTreeSet<&'a str>, HandshakeError> {
    if capabilities.len() > MAX_CAPABILITIES {
        return Err(HandshakeError::TooManyCapabilities {
            field,
            count: capabilities.len(),
            max: MAX_CAPABILITIES,
        });
    }
    let mut normalized = BTreeSet::new();
    for capability in capabilities {
        if !is_valid_capability(capability) {
            return Err(HandshakeError::MalformedCapability {
                field,
                capability: bounded_capability_for_error(capability),
            });
        }
        if !normalized.insert(capability.as_str()) {
            return Err(HandshakeError::DuplicateCapability {
                field,
                capability: capability.clone(),
            });
        }
    }
    Ok(normalized)
}

fn is_valid_capability(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_CAPABILITY_BYTES
        && value.starts_with("openshell.")
        && value.split('.').count() >= 3
        && value.split('.').all(|segment| {
            !segment.is_empty()
                && segment
                    .bytes()
                    .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
        })
}

fn bounded_capability_for_error(raw: &str) -> String {
    if raw.len() <= MAX_CAPABILITY_BYTES {
        return raw.to_owned();
    }
    let prefix: String = raw
        .char_indices()
        .take_while(|(idx, ch)| idx + ch.len_utf8() <= MAX_CAPABILITY_BYTES)
        .map(|(_, ch)| ch)
        .collect();
    format!("{prefix}... ({} bytes)", raw.len())
}

#[cfg(test)]
mod tests;
