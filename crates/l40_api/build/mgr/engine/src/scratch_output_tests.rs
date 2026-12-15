use super::*;

#[test]
fn scratch_output_permission_targets_skip_registered_digest_dirs() {
    let tempdir = tempfile::tempdir().expect("tempdir");
    let output_dir = tempdir.path().join("seed");
    fs::create_dir(&output_dir).expect("create output dir");
    fs::write(output_dir.join("rootfs.ext4"), b"rootfs").expect("write rootfs");
    fs::write(output_dir.join("metadata.json"), b"{}").expect("write metadata");
    let digest_dir = output_dir.join("sha256:old-build");
    fs::create_dir(&digest_dir).expect("create digest dir");
    fs::write(digest_dir.join("rootfs.ext4"), b"old rootfs").expect("write digest rootfs");

    let targets = scratch_output_permission_targets(&output_dir).expect("targets");

    assert_eq!(
        targets,
        vec![
            output_dir.clone(),
            output_dir.join("rootfs.ext4"),
            output_dir.join("metadata.json"),
        ]
    );
}

#[tokio::test]
async fn installed_guest_versions_come_from_both_binaries_not_the_builder() {
    let directory = tempfile::tempdir().unwrap();
    for (service_version, expected) in [("9.4.2", Some("9.4.2")), ("9.4.3", None)] {
        for (name, version) in [("spaced", "9.4.2"), ("spaced-svc", service_version)] {
            let path = directory.path().join(name);
            fs::write(
                &path,
                format!("#!/bin/sh\nprintf '%s\\n' '{name} {version}'\n"),
            )
            .unwrap();
            fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
        }
        assert_eq!(
            installed_guest_binary_version(directory.path())
                .await
                .ok()
                .as_deref(),
            expected
        );
    }
}

#[test]
fn prebuilt_seed_config_requires_paired_path_and_valid_sha256() {
    let digest = "A".repeat(64);
    let expected_digest = "a".repeat(64);

    assert_eq!(parse_prebuilt_seed_config_with(|_| None).unwrap(), None);

    let err = parse_prebuilt_seed_config_with(|name| match name {
        PREBUILT_SEED_ROOTFS_ENV => Some("/space/seed/rootfs.ext4".to_string()),
        _ => None,
    })
    .unwrap_err();
    assert!(
        err.to_string().contains(PREBUILT_SEED_ROOTFS_SHA256_ENV),
        "unexpected error: {err}"
    );

    let err = parse_prebuilt_seed_config_with(|name| match name {
        PREBUILT_SEED_ROOTFS_SHA256_ENV => Some(digest.clone()),
        _ => None,
    })
    .unwrap_err();
    assert!(
        err.to_string().contains(PREBUILT_SEED_ROOTFS_ENV),
        "unexpected error: {err}"
    );

    let err = parse_prebuilt_seed_config_with(|name| match name {
        PREBUILT_SEED_ROOTFS_ENV => Some("/space/seed/rootfs.ext4".to_string()),
        PREBUILT_SEED_ROOTFS_SHA256_ENV => Some("not-a-sha256".to_string()),
        _ => None,
    })
    .unwrap_err();
    assert!(
        err.to_string().contains("64-character hex sha256"),
        "unexpected error: {err}"
    );

    let parsed = parse_prebuilt_seed_config_with(|name| match name {
        PREBUILT_SEED_ROOTFS_ENV => Some(" /space/seed/rootfs.ext4 ".to_string()),
        PREBUILT_SEED_ROOTFS_SHA256_ENV => Some(format!("sha256:{digest}")),
        _ => None,
    })
    .unwrap()
    .expect("valid prebuilt seed config");
    assert_eq!(
        parsed,
        PrebuiltSeedConfig {
            rootfs_path: PathBuf::from("/space/seed/rootfs.ext4"),
            sha256: expected_digest,
            immutable: false,
        }
    );
}

#[test]
fn prebuilt_seed_config_immutable_is_fail_closed() {
    let digest = "b".repeat(64);

    // Immutable=true without path and sha256 fails closed.
    let err = parse_prebuilt_seed_config_with(|name| match name {
        PREBUILT_SEED_IMMUTABLE_ENV => Some("true".to_string()),
        _ => None,
    })
    .unwrap_err();
    assert!(
        err.to_string().contains(PREBUILT_SEED_IMMUTABLE_ENV),
        "unexpected error: {err}"
    );

    // Immutable=1 with only path fails closed.
    let err = parse_prebuilt_seed_config_with(|name| match name {
        PREBUILT_SEED_IMMUTABLE_ENV => Some("1".to_string()),
        PREBUILT_SEED_ROOTFS_ENV => Some("/space/seed/rootfs.ext4".to_string()),
        _ => None,
    })
    .unwrap_err();
    assert!(
        err.to_string().contains(PREBUILT_SEED_ROOTFS_SHA256_ENV),
        "unexpected error: {err}"
    );

    // Invalid boolean value fails closed even if path/sha256 are unset.
    let err = parse_prebuilt_seed_config_with(|name| match name {
        PREBUILT_SEED_IMMUTABLE_ENV => Some("yes".to_string()),
        _ => None,
    })
    .unwrap_err();
    assert!(
        err.to_string().contains(PREBUILT_SEED_IMMUTABLE_ENV),
        "unexpected error: {err}"
    );

    // Explicit false without path/sha256 stays None.
    assert_eq!(
        parse_prebuilt_seed_config_with(|name| match name {
            PREBUILT_SEED_IMMUTABLE_ENV => Some("false".to_string()),
            _ => None,
        })
        .unwrap(),
        None
    );

    // Valid true and 0 with paired path + sha256.
    let immutable_true = parse_prebuilt_seed_config_with(|name| match name {
        PREBUILT_SEED_ROOTFS_ENV => Some("/space/seed/rootfs.ext4".to_string()),
        PREBUILT_SEED_ROOTFS_SHA256_ENV => Some(digest.clone()),
        PREBUILT_SEED_IMMUTABLE_ENV => Some("1".to_string()),
        _ => None,
    })
    .unwrap()
    .expect("valid immutable config");
    assert_eq!(
        immutable_true,
        PrebuiltSeedConfig {
            rootfs_path: PathBuf::from("/space/seed/rootfs.ext4"),
            sha256: digest.clone(),
            immutable: true,
        }
    );

    let immutable_false = parse_prebuilt_seed_config_with(|name| match name {
        PREBUILT_SEED_ROOTFS_ENV => Some("/space/seed/rootfs.ext4".to_string()),
        PREBUILT_SEED_ROOTFS_SHA256_ENV => Some(digest.clone()),
        PREBUILT_SEED_IMMUTABLE_ENV => Some("0".to_string()),
        _ => None,
    })
    .unwrap()
    .expect("valid mutable config");
    assert!(!immutable_false.immutable);
}

#[test]
fn parse_builder_transport_defaults_to_ssh_and_fails_closed() {
    use crate::guest_session::{
        BUILDER_TRANSPORT_ENV, BuilderTransport, parse_builder_transport_with,
    };

    assert_eq!(
        parse_builder_transport_with(|_| None).unwrap(),
        BuilderTransport::Ssh
    );
    assert_eq!(
        parse_builder_transport_with(|name| {
            (name == BUILDER_TRANSPORT_ENV).then(|| "   ".to_string())
        })
        .unwrap(),
        BuilderTransport::Ssh
    );
    assert_eq!(
        parse_builder_transport_with(|name| {
            (name == BUILDER_TRANSPORT_ENV).then(|| "SSH".to_string())
        })
        .unwrap(),
        BuilderTransport::Ssh
    );
    assert_eq!(
        parse_builder_transport_with(|name| {
            (name == BUILDER_TRANSPORT_ENV).then(|| " spaced ".to_string())
        })
        .unwrap(),
        BuilderTransport::Spaced
    );

    let err = parse_builder_transport_with(|name| {
        (name == BUILDER_TRANSPORT_ENV).then(|| "grpc".to_string())
    })
    .unwrap_err();
    assert!(
        err.to_string().contains(BUILDER_TRANSPORT_ENV),
        "unexpected error: {err}"
    );
}

#[test]
fn should_inject_mitm_ca_follows_transport_default_and_explicit_override() {
    assert!(!should_inject_mitm_ca_with(BuilderTransport::Ssh, |_| None).unwrap());
    assert!(should_inject_mitm_ca_with(BuilderTransport::Spaced, |_| None).unwrap());

    assert!(
        should_inject_mitm_ca_with(BuilderTransport::Ssh, |name| {
            (name == BUILDER_INJECT_MITM_CA_ENV).then(|| "1".to_string())
        })
        .unwrap()
    );
    assert!(
        !should_inject_mitm_ca_with(BuilderTransport::Spaced, |name| {
            (name == BUILDER_INJECT_MITM_CA_ENV).then(|| "false".to_string())
        })
        .unwrap()
    );

    let err = should_inject_mitm_ca_with(BuilderTransport::Spaced, |name| {
        (name == BUILDER_INJECT_MITM_CA_ENV).then(|| "maybe".to_string())
    })
    .unwrap_err();
    assert!(
        err.to_string().contains(BUILDER_INJECT_MITM_CA_ENV),
        "unexpected error: {err}"
    );
}

#[test]
fn split_pem_certificates_validates_single_multi_and_rejects_invalid() {
    let single =
        "-----BEGIN CERTIFICATE-----\nMIIB+jCCAWGgAwIBAgIJAQ==\n-----END CERTIFICATE-----\n";
    let parsed_single = split_pem_certificates(single).expect("single cert");
    assert_eq!(parsed_single, vec![single.to_string()]);

    let multi = "\r\n-----BEGIN CERTIFICATE-----\r\nAAAA\r\nBBBB\r\n-----END CERTIFICATE-----\r\n\r\n-----BEGIN CERTIFICATE-----\nCCCC==\n-----END CERTIFICATE-----\n";
    let parsed_multi = split_pem_certificates(multi).expect("multi cert");
    assert_eq!(
        parsed_multi,
        vec![
            "-----BEGIN CERTIFICATE-----\nAAAA\nBBBB\n-----END CERTIFICATE-----\n".to_string(),
            "-----BEGIN CERTIFICATE-----\nCCCC==\n-----END CERTIFICATE-----\n".to_string(),
        ]
    );

    // Empty bundle rejected.
    split_pem_certificates("   \n\t\n").unwrap_err();
    // Non-certificate PEM block rejected.
    split_pem_certificates("-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n")
        .unwrap_err();
    // Garbage outside certificate block rejected.
    split_pem_certificates("not a pem\n").unwrap_err();
    // Empty certificate body rejected.
    split_pem_certificates("-----BEGIN CERTIFICATE-----\n-----END CERTIFICATE-----\n").unwrap_err();
    // Unterminated block rejected.
    split_pem_certificates("-----BEGIN CERTIFICATE-----\nAAAA\n").unwrap_err();
    // Invalid base64 inside certificate rejected.
    split_pem_certificates(
        "-----BEGIN CERTIFICATE-----\nnot valid base64!\n-----END CERTIFICATE-----\n",
    )
    .unwrap_err();
}

#[test]
fn stage_immutable_prebuilt_seed_preserves_bytes_and_writes_schema_v2_metadata() {
    use sha2::{Digest as _, Sha256};

    let tempdir = tempfile::tempdir().expect("tempdir");
    let source_path = tempdir.path().join("source-seed.ext4");
    let payload = b"hermetic-immutable-ext4-seed-bytes-0123456789";
    fs::write(&source_path, payload).expect("write source rootfs");
    let expected_sha256 = hex::encode(Sha256::digest(payload));

    let output_dir = tempdir.path().join("staging");
    let prebuilt = PrebuiltSeedConfig {
        rootfs_path: source_path.clone(),
        sha256: expected_sha256.clone(),
        immutable: true,
    };
    let kernel_digest = "c".repeat(64);
    let fields = execution_binding::ScratchExecutionFields {
        runtime_kind: "firecracker".to_string(),
        runtime_version: "1.14.0".to_string(),
        state_format: "firecracker-snapshot".to_string(),
        state_format_version: "1".to_string(),
        kernel_format: "vmlinux".to_string(),
        kernel_version: Some("6.12.0".to_string()),
        kernel_digest: Some(format!("sha256:{kernel_digest}")),
    };

    stage_immutable_prebuilt_seed("seed", &prebuilt, &output_dir, "x86_64", "0.12.3", &fields)
        .expect("stage immutable seed");

    let staged_rootfs = output_dir.join("rootfs.ext4");
    assert_eq!(
        fs::read(&staged_rootfs).expect("read staged rootfs"),
        payload
    );

    let metadata_bytes =
        fs::read(output_dir.join("metadata.json")).expect("read staged metadata.json");
    let raw: serde_json::Value =
        serde_json::from_slice(&metadata_bytes).expect("parse metadata.json");
    assert_eq!(raw["schema_version"], 2);
    assert_eq!(raw["id"], "seed");
    assert_eq!(raw["name"], "seed");
    assert_eq!(raw["base"], "");
    assert_eq!(
        raw["base_image"],
        format!("prebuilt:sha256:{expected_sha256}")
    );
    assert_eq!(raw["arch"], "x86_64");
    assert_eq!(raw["spaced_version"], "0.12.3");
    assert_eq!(raw["recipe"], "");
    assert_eq!(raw["steps_count"], 0);
    assert_eq!(raw["vcpu"], 0);
    assert_eq!(raw["memory_mib"], 0);
    assert_eq!(raw["execution"]["runtime"]["kind"], "firecracker");
    assert_eq!(raw["execution"]["runtime"]["version"], "1.14.0");
    assert_eq!(raw["execution"]["guest"]["os"], "linux");
    assert_eq!(raw["execution"]["guest"]["architecture"], "x86_64");
    assert_eq!(
        raw["execution"]["state_format"]["format"],
        "firecracker-snapshot"
    );
    assert_eq!(raw["execution"]["state_format"]["version"], "1");
    assert_eq!(raw["execution"]["components"][0]["kind"], "kernel");
    assert_eq!(raw["execution"]["components"][0]["role"], "boot");
    assert_eq!(raw["execution"]["components"][0]["version"], "6.12.0");
    assert_eq!(
        raw["execution"]["components"][0]["digest"],
        format!("sha256:{kernel_digest}")
    );
    assert_eq!(raw["execution"]["components"][0]["format"], "vmlinux");

    // Verify metadata.json also parses cleanly through the workspace TemplateMetadata schema.
    let parsed_metadata = execution_binding::read_metadata(&output_dir.join("metadata.json"))
        .expect("read_metadata accepts schema v2 output");
    assert_eq!(parsed_metadata.id, "seed");
    assert_eq!(parsed_metadata.spaced_version.as_deref(), Some("0.12.3"));
}

#[test]
fn stage_immutable_prebuilt_seed_fails_closed_on_sha256_mismatch() {
    let tempdir = tempfile::tempdir().expect("tempdir");
    let source_path = tempdir.path().join("source-seed.ext4");
    fs::write(&source_path, b"corrupt-or-unexpected-bytes").expect("write source rootfs");

    let output_dir = tempdir.path().join("staging");
    let prebuilt = PrebuiltSeedConfig {
        rootfs_path: source_path,
        sha256: "0".repeat(64),
        immutable: true,
    };
    let fields = execution_binding::legacy_scratch_execution_fields(None);

    let err =
        stage_immutable_prebuilt_seed("seed", &prebuilt, &output_dir, "x86_64", "0.12.3", &fields)
            .unwrap_err();
    assert!(
        err.to_string().contains("SHA-256 mismatch"),
        "unexpected error: {err}"
    );
    assert!(
        !output_dir.join("rootfs.ext4").exists(),
        "corrupt rootfs.ext4 must not be left behind"
    );
    assert!(
        !output_dir.join("metadata.json").exists(),
        "metadata.json must not be written after rootfs verification failure"
    );
}
