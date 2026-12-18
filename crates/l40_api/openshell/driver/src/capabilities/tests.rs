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
