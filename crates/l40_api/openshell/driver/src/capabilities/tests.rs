use std::path::PathBuf;

use super::*;

fn sample_config() -> DriverConfig {
    DriverConfig::new(
        PathBuf::from("/tmp/openshell-space.sock"),
        "https://space.example.invalid"
            .parse()
            .expect("valid endpoint"),
    )
}

fn compatible_gateway() -> PeerMetadata {
    PeerMetadata {
        protocol_version: Some(ProtocolVersion { major: 1, minor: 0 }),
        implementation_name: "openshell/gateway".to_owned(),
        implementation_version: "0.1.13".to_owned(),
        supported_capabilities: vec![COMPUTE_CONTRACT_CAPABILITY.to_owned()],
        required_capabilities: vec![COMPUTE_CONTRACT_CAPABILITY.to_owned()],
    }
}

#[test]
fn capabilities_advertise_host_enforced_posture_without_unimplemented_features() {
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

    for unimplemented in UNIMPLEMENTED_CAPABILITIES {
        assert!(
            !ext.supported_capabilities
                .iter()
                .any(|c| c == unimplemented),
            "unimplemented capability {unimplemented} must not be advertised"
        );
    }
}

#[test]
fn handshake_accepts_same_major_newer_minor_gateway() {
    let driver = driver_peer_metadata();
    let mut gateway = compatible_gateway();
    gateway.protocol_version = Some(ProtocolVersion { major: 1, minor: 2 });
    assert_eq!(validate_gateway_metadata(Some(&gateway), &driver), Ok(()));
}

#[test]
fn handshake_rejects_gateway_without_the_compute_contract() {
    let driver = driver_peer_metadata();
    let mut gateway = compatible_gateway();
    gateway.supported_capabilities.clear();
    gateway.required_capabilities.clear();
    assert_eq!(
        validate_gateway_metadata(Some(&gateway), &driver),
        Err(HandshakeError::MissingDriverRequirement(
            COMPUTE_CONTRACT_CAPABILITY.to_owned()
        ))
    );
}

#[test]
fn handshake_rejects_missing_gateway_metadata() {
    let driver = driver_peer_metadata();
    assert_eq!(
        validate_gateway_metadata(None, &driver),
        Err(HandshakeError::MissingGatewayMetadata)
    );
}

#[test]
fn handshake_rejects_missing_protocol_version() {
    let driver = driver_peer_metadata();
    let gateway = PeerMetadata {
        protocol_version: None,
        implementation_name: "sample".to_owned(),
        implementation_version: String::new(),
        supported_capabilities: Vec::new(),
        required_capabilities: Vec::new(),
    };
    assert_eq!(
        validate_gateway_metadata(Some(&gateway), &driver),
        Err(HandshakeError::MissingProtocolVersion)
    );
}

#[test]
fn handshake_rejects_incompatible_major_version() {
    let driver = driver_peer_metadata();
    let mut gateway = compatible_gateway();
    gateway.protocol_version = Some(ProtocolVersion { major: 2, minor: 0 });
    gateway.required_capabilities.clear();
    assert_eq!(
        validate_gateway_metadata(Some(&gateway), &driver),
        Err(HandshakeError::IncompatibleMajorVersion {
            expected: 1,
            actual: 2,
        })
    );
}

#[test]
fn handshake_rejects_malformed_capabilities() {
    let driver = driver_peer_metadata();
    // Far longer than the limit, with a two-byte character straddling it, so
    // the error text is bounded only if it is cut on a character boundary.
    let oversized = format!(
        "{}{}",
        "a".repeat(MAX_CAPABILITY_BYTES - 1),
        "\u{e9}".repeat(4 * MAX_CAPABILITY_BYTES)
    );
    let malformed_cases = [
        "",
        "NOT-NAMESPACED",
        "other.compute.contract",
        "openshell.compute",
        "openshell..contract",
        "openshell.compute.bad_cap",
        "openshell.compute.UPPER",
        oversized.as_str(),
    ];

    for bad in malformed_cases {
        let mut in_supported = compatible_gateway();
        in_supported.supported_capabilities.push(bad.to_owned());
        let err = validate_gateway_metadata(Some(&in_supported), &driver)
            .expect_err("malformed supported capability must be rejected");
        match err {
            HandshakeError::MalformedCapability { field, capability } => {
                assert_eq!(field, "supported_capabilities");
                assert!(
                    capability.len() <= MAX_CAPABILITY_BYTES + 32,
                    "error text must stay bounded for input {bad:?}, got len {}",
                    capability.len()
                );
            }
            other => panic!("expected MalformedCapability for {bad:?}, got {other:?}"),
        }

        let mut in_required = compatible_gateway();
        in_required.required_capabilities.push(bad.to_owned());
        let err = validate_gateway_metadata(Some(&in_required), &driver)
            .expect_err("malformed required capability must be rejected");
        assert!(
            matches!(
                err,
                HandshakeError::MalformedCapability {
                    field: "required_capabilities",
                    ..
                }
            ),
            "expected MalformedCapability on required_capabilities for {bad:?}, got {err:?}"
        );
    }
}

#[test]
fn handshake_rejects_duplicate_capabilities() {
    let driver = driver_peer_metadata();

    let mut dup_supported = compatible_gateway();
    dup_supported
        .supported_capabilities
        .push(COMPUTE_CONTRACT_CAPABILITY.to_owned());
    assert_eq!(
        validate_gateway_metadata(Some(&dup_supported), &driver),
        Err(HandshakeError::DuplicateCapability {
            field: "supported_capabilities",
            capability: COMPUTE_CONTRACT_CAPABILITY.to_owned(),
        })
    );

    let mut dup_required = compatible_gateway();
    dup_required
        .required_capabilities
        .push(COMPUTE_CONTRACT_CAPABILITY.to_owned());
    assert_eq!(
        validate_gateway_metadata(Some(&dup_required), &driver),
        Err(HandshakeError::DuplicateCapability {
            field: "required_capabilities",
            capability: COMPUTE_CONTRACT_CAPABILITY.to_owned(),
        })
    );
}

#[test]
fn handshake_rejects_too_many_capabilities() {
    let driver = driver_peer_metadata();
    let excess: Vec<String> = (0..=MAX_CAPABILITIES)
        .map(|i| format!("openshell.compute.cap-{i}"))
        .collect();

    let mut too_many_supported = compatible_gateway();
    too_many_supported.supported_capabilities = excess.clone();
    assert_eq!(
        validate_gateway_metadata(Some(&too_many_supported), &driver),
        Err(HandshakeError::TooManyCapabilities {
            field: "supported_capabilities",
            count: MAX_CAPABILITIES + 1,
            max: MAX_CAPABILITIES,
        })
    );

    let mut too_many_required = compatible_gateway();
    too_many_required.required_capabilities = excess;
    assert_eq!(
        validate_gateway_metadata(Some(&too_many_required), &driver),
        Err(HandshakeError::TooManyCapabilities {
            field: "required_capabilities",
            count: MAX_CAPABILITIES + 1,
            max: MAX_CAPABILITIES,
        })
    );
}

#[test]
fn handshake_rejects_every_unimplemented_gateway_requirement() {
    let driver = driver_peer_metadata();
    for unimplemented in UNIMPLEMENTED_CAPABILITIES {
        let mut gateway = compatible_gateway();
        gateway.required_capabilities = vec![(*unimplemented).to_owned()];
        assert_eq!(
            validate_gateway_metadata(Some(&gateway), &driver),
            Err(HandshakeError::UnsupportedGatewayRequirement(
                (*unimplemented).to_owned()
            ))
        );
    }
}

#[test]
fn advertised_capabilities_match_upstream_identifier_grammar() {
    let driver = driver_peer_metadata();
    normalize_capabilities("supported_capabilities", &driver.supported_capabilities)
        .expect("driver supported_capabilities must satisfy upstream grammar and uniqueness");
    normalize_capabilities("required_capabilities", &driver.required_capabilities)
        .expect("driver required_capabilities must satisfy upstream grammar and uniqueness");
}
