//! Capability handshake and protocol negotiation for the SPACE compute driver.
//!
//! SPACE enforces network policy on the host with an unchanged Firecracker
//! guest:
//! - No OpenShell supervisor runs inside the guest (`driver_reports_runtime_readiness = true`,
//!   `supports_sandbox_authentication = false`).
//! - Network egress policy is enforced per sandbox, not per guest binary.
//! - Unsupported capabilities (guest supervisor, per-program network policy,
//!   suspend/resume, stopped-sandbox configuration updates, rootfs tar staging)
//!   are explicitly omitted and rejected if required by the gateway.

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
pub const PROTOCOL_MAJOR: u32 = 1;

/// Compute extension protocol minor version supported by this driver.
pub const PROTOCOL_MINOR: u32 = 0;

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

/// Upstream OpenShell compute capabilities SPACE explicitly does not support
/// and must never advertise.
pub const UNSUPPORTED_CAPABILITIES: &[&str] = &[
    "openshell.compute.launch-authentication",
    "openshell.compute.isolation-backend",
    "openshell.compute.suspend-resume",
    "openshell.compute.update-sandbox-configuration",
];

/// Errors returned when gateway metadata fails compute protocol negotiation.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum HandshakeError {
    #[error(
        "gateway protocol_version major {actual} is incompatible with supported major {expected}"
    )]
    IncompatibleMajorVersion { expected: u32, actual: u32 },
    #[error("driver does not support gateway-required capability {0:?}")]
    UnsupportedGatewayRequirement(String),
    #[error("gateway does not support driver-required capability {0:?}")]
    MissingDriverRequirement(String),
}

/// Builds the SPACE driver's `PeerMetadata` advertised during `GetCapabilities`.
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
        required_capabilities: Vec::new(),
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
/// Rejects incompatible major versions and any gateway-required capability that
/// SPACE does not advertise (including unsupported capabilities such as
/// per-program policy, guest supervisor, or suspend/resume).
pub fn validate_gateway_metadata(
    gateway: Option<&PeerMetadata>,
    driver: &PeerMetadata,
) -> Result<(), HandshakeError> {
    let Some(gateway) = gateway else {
        // Older or diagnostic callers may omit PeerMetadata; when present,
        // enforce strict version and capability negotiation.
        return Ok(());
    };

    if let Some(version) = gateway.protocol_version.as_ref()
        && version.major != PROTOCOL_MAJOR
    {
        return Err(HandshakeError::IncompatibleMajorVersion {
            expected: PROTOCOL_MAJOR,
            actual: version.major,
        });
    }

    for required in &gateway.required_capabilities {
        if !driver
            .supported_capabilities
            .iter()
            .any(|cap| cap == required)
        {
            return Err(HandshakeError::UnsupportedGatewayRequirement(
                required.clone(),
            ));
        }
    }

    for required in &driver.required_capabilities {
        if !gateway
            .supported_capabilities
            .iter()
            .any(|cap| cap == required)
        {
            return Err(HandshakeError::MissingDriverRequirement(required.clone()));
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;

    fn sample_config() -> DriverConfig {
        DriverConfig::new(
            PathBuf::from("/tmp/openshell-space.sock"),
            "https://space.example".to_owned(),
        )
    }

    #[test]
    fn capabilities_advertise_host_enforced_posture_without_unsupported_features() {
        let resp = build_capabilities_response(&sample_config());
        assert_eq!(resp.driver_name, DRIVER_NAME);
        assert_eq!(resp.default_image, "seed:latest");
        assert!(
            resp.driver_reports_runtime_readiness,
            "SPACE must report runtime readiness itself because no OpenShell supervisor runs in the guest"
        );
        assert!(
            !resp.supports_sandbox_authentication,
            "SPACE must not advertise guest supervisor bootstrap authentication"
        );
        assert_eq!(resp.rootfs_tar_max_bytes, 0);
        assert!(resp.rootfs_tar_staging_dir.is_empty());
        assert!(resp.resource_admission_policy.starts_with("v1:"));

        let ext = resp.extension.expect("extension metadata must be present");
        let version = ext.protocol_version.expect("protocol_version must be set");
        assert_eq!((version.major, version.minor), (1, 0));
        assert_eq!(ext.implementation_name, IMPLEMENTATION_NAME);
        assert!(
            ext.supported_capabilities
                .iter()
                .any(|c| c == COMPUTE_CONTRACT_CAPABILITY)
        );
        assert!(
            ext.supported_capabilities
                .iter()
                .any(|c| c == CAP_NO_GUEST_SUPERVISOR)
        );
        assert!(
            ext.supported_capabilities
                .iter()
                .any(|c| c == CAP_SANDBOX_WIDE_NETWORK_POLICY)
        );

        for unsupported in UNSUPPORTED_CAPABILITIES {
            assert!(
                !ext.supported_capabilities.iter().any(|c| c == unsupported),
                "unsupported capability {unsupported} must never be advertised"
            );
        }
    }

    #[test]
    fn handshake_accepts_compatible_v1_gateway() {
        let driver = driver_peer_metadata();
        let gateway = PeerMetadata {
            protocol_version: Some(ProtocolVersion { major: 1, minor: 2 }),
            implementation_name: "openshell/gateway".to_owned(),
            implementation_version: "0.1.13".to_owned(),
            supported_capabilities: vec![COMPUTE_CONTRACT_CAPABILITY.to_owned()],
            required_capabilities: vec![COMPUTE_CONTRACT_CAPABILITY.to_owned()],
        };
        assert_eq!(validate_gateway_metadata(Some(&gateway), &driver), Ok(()));
    }

    #[test]
    fn handshake_rejects_incompatible_major_version() {
        let driver = driver_peer_metadata();
        let gateway = PeerMetadata {
            protocol_version: Some(ProtocolVersion { major: 2, minor: 0 }),
            implementation_name: "openshell/gateway".to_owned(),
            implementation_version: "2.0.0".to_owned(),
            supported_capabilities: vec![COMPUTE_CONTRACT_CAPABILITY.to_owned()],
            required_capabilities: Vec::new(),
        };
        assert_eq!(
            validate_gateway_metadata(Some(&gateway), &driver),
            Err(HandshakeError::IncompatibleMajorVersion {
                expected: 1,
                actual: 2,
            })
        );
    }

    #[test]
    fn handshake_rejects_every_unsupported_gateway_requirement() {
        let driver = driver_peer_metadata();
        for unsupported in UNSUPPORTED_CAPABILITIES {
            let gateway = PeerMetadata {
                protocol_version: Some(ProtocolVersion { major: 1, minor: 0 }),
                implementation_name: "openshell/gateway".to_owned(),
                implementation_version: "0.1.13".to_owned(),
                supported_capabilities: vec![COMPUTE_CONTRACT_CAPABILITY.to_owned()],
                required_capabilities: vec![(*unsupported).to_owned()],
            };
            assert_eq!(
                validate_gateway_metadata(Some(&gateway), &driver),
                Err(HandshakeError::UnsupportedGatewayRequirement(
                    (*unsupported).to_owned()
                ))
            );
        }
    }

    #[test]
    fn advertised_capabilities_match_upstream_identifier_grammar() {
        let driver = driver_peer_metadata();
        for cap in driver
            .supported_capabilities
            .iter()
            .chain(driver.required_capabilities.iter())
        {
            assert!(
                cap.starts_with("openshell.")
                    && cap.split('.').count() >= 3
                    && cap.split('.').all(|seg| !seg.is_empty()
                        && seg
                            .bytes()
                            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')),
                "capability {cap:?} must satisfy OpenShell v0.1.13 valid_capability grammar"
            );
        }
    }
}
