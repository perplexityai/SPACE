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

/// Writes an executable test script without this process ever holding a
/// writable descriptor to it. libtest runs tests on many threads, and a
/// sibling test that forks inherits any such descriptor until its child
/// execs; exec of a file still open for writing anywhere fails with ETXTBSY
/// ("Text file busy"). `cp` writes the file in its own process, which has
/// exited before this returns, and `chmod` opens no descriptor.
fn write_executable_script(path: &Path, contents: &str) {
    let staged = tempfile::NamedTempFile::new().expect("stage script");
    fs::write(staged.path(), contents).expect("write staged script");
    let status = std::process::Command::new("cp")
        .arg("--")
        .arg(staged.path())
        .arg(path)
        .status()
        .expect("run cp");
    assert!(
        status.success(),
        "cp to {} failed: {status}",
        path.display()
    );
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).expect("chmod script");
}

#[tokio::test]
async fn installed_guest_versions_come_from_both_binaries_not_the_builder() {
    let directory = tempfile::tempdir().unwrap();
    for (service_version, expected) in [
        ("9.4.2", Ok("9.4.2")),
        (
            "9.4.3",
            Err("installed spaced and spaced-svc versions differ"),
        ),
    ] {
        for (name, version) in [("spaced", "9.4.2"), ("spaced-svc", service_version)] {
            write_executable_script(
                &directory.path().join(name),
                &format!("#!/bin/sh\nprintf '%s\\n' '{name} {version}'\n"),
            );
        }
        // Compare the error text, not just `is_err`: a failed exec must not
        // pass as the expected version mismatch.
        let actual = installed_guest_binary_version(directory.path())
            .await
            .map_err(|error| error.to_string());
        assert_eq!(
            actual.as_deref().map_err(String::as_str),
            expected,
            "spaced-svc {service_version}"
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
fn parse_builder_transport_defaults_to_spaced_and_fails_closed() {
    use crate::guest_session::{
        BUILDER_TRANSPORT_ENV, BuilderTransport, parse_builder_transport_with,
    };

    assert_eq!(
        parse_builder_transport_with(|_| None).unwrap(),
        BuilderTransport::Spaced
    );
    assert_eq!(
        parse_builder_transport_with(|name| {
            (name == BUILDER_TRANSPORT_ENV).then(|| "   ".to_string())
        })
        .unwrap(),
        BuilderTransport::Spaced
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
fn should_inject_mitm_ca_requires_explicit_opt_in() {
    assert!(!should_inject_mitm_ca_with(|_| None).unwrap());
    assert!(
        should_inject_mitm_ca_with(|name| {
            (name == BUILDER_INJECT_MITM_CA_ENV).then(|| "1".to_string())
        })
        .unwrap()
    );
    assert!(
        should_inject_mitm_ca_with(|name| {
            (name == BUILDER_INJECT_MITM_CA_ENV).then(|| "true".to_string())
        })
        .unwrap()
    );
    assert!(
        !should_inject_mitm_ca_with(|name| {
            (name == BUILDER_INJECT_MITM_CA_ENV).then(|| "false".to_string())
        })
        .unwrap()
    );
    assert!(
        !should_inject_mitm_ca_with(|name| {
            (name == BUILDER_INJECT_MITM_CA_ENV).then(|| "0".to_string())
        })
        .unwrap()
    );

    let err = should_inject_mitm_ca_with(|name| {
        (name == BUILDER_INJECT_MITM_CA_ENV).then(|| "maybe".to_string())
    })
    .unwrap_err();
    assert!(
        err.to_string().contains(BUILDER_INJECT_MITM_CA_ENV),
        "unexpected error: {err}"
    );
}

#[test]
fn read_mitm_ca_bundle_errors_when_bundle_is_missing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let missing_path = dir.path().join("missing-mitm-root-ca.pem");
    let missing_str = missing_path.to_str().expect("utf8 path");

    let err = read_mitm_ca_bundle(missing_str).unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains(BUILDER_INJECT_MITM_CA_ENV) && msg.contains(missing_str),
        "unexpected error: {msg}"
    );
}

const TEST_CLEAN_CA_PEM: &str = "\
-----BEGIN CERTIFICATE-----
MIIBSDCB+6ADAgECAhQBjNZwwTqsCmWOEnAemiil9nF7STAFBgMrZXAwGjEYMBYG
A1UEAwwPRXhhbXBsZSBUZXN0IENBMB4XDTI2MTIxNTAzNDIzOFoXDTM2MTIxMjAz
NDIzOFowGjEYMBYGA1UEAwwPRXhhbXBsZSBUZXN0IENBMCowBQYDK2VwAyEAoMJk
/Z/QP1/pOuB2Chd4kzCCF80JakPeZeOM462JpIWjUzBRMB0GA1UdDgQWBBRSAcRi
lZcb2CP5rIcU2YnAUXtr1zAfBgNVHSMEGDAWgBRSAcRilZcb2CP5rIcU2YnAUXtr
1zAPBgNVHRMBAf8EBTADAQH/MAUGAytlcANBAO1pIZQkqWfnhTTT7LOFhwJtI31G
UPll7ARjLYdguwY2kefDMtx2DPjdqGCD1IREztD/Nn44qbuDrnSO0jf9+wI=
-----END CERTIFICATE-----
";

const TEST_SPACE_MITM_CA_PEM: &str = "\
-----BEGIN CERTIFICATE-----
MIIBWTCCAQugAwIBAgIUT0tbOY1xaCpI8OKLnMdDJ05A90owBQYDK2VwMCIxIDAe
BgNVBAMMF1NQQUNFIE1JVE0gVGVzdCBSb290IENBMB4XDTI2MTIxNTAzNDIzOFoX
DTM2MTIxMjAzNDIzOFowIjEgMB4GA1UEAwwXU1BBQ0UgTUlUTSBUZXN0IFJvb3Qg
Q0EwKjAFBgMrZXADIQA0YHYn8hvA1RlefW2ntISeSl7fYAz3gZIT3CuSfqh0CaNT
MFEwHQYDVR0OBBYEFLafPejMQa2QQQpwj+c1ITpmzms7MB8GA1UdIwQYMBaAFLaf
PejMQa2QQQpwj+c1ITpmzms7MA8GA1UdEwEB/wQFMAMBAf8wBQYDK2VwA0EAeUWD
+mliilBcjJMBH/GoMAOz9XAALRyNSOeiWSeUhq0EGVjHIo3BCAvaDaUBzJK+fOmA
AxjITV5FRE/Ix1GaCQ==
-----END CERTIFICATE-----
";

fn resolve_mke2fs_bin() -> PathBuf {
    if let Ok(rlocation) = std::env::var("SPACE_SEED_MKE2FS_RLOCATION")
        && let Some(path) = resolve_bazel_runfile(&rlocation)
    {
        return path;
    }
    for candidate in ["/usr/sbin/mke2fs", "/sbin/mke2fs"] {
        let path = Path::new(candidate);
        if path.is_file() {
            return path.to_path_buf();
        }
    }
    PathBuf::from("mke2fs")
}

fn create_test_ext4_image(root_dir: &Path, image_path: &Path) {
    let status = std::process::Command::new(resolve_mke2fs_bin())
        .args(["-t", "ext4", "-q", "-d"])
        .arg(root_dir)
        .arg(image_path)
        .arg("2M")
        .status()
        .expect("run mke2fs");
    assert!(status.success(), "mke2fs failed with status {status}");
}

#[test]
fn split_pem_certificates_validates_single_multi_and_rejects_invalid() {
    let parsed_single = split_pem_certificates(TEST_CLEAN_CA_PEM).expect("single cert");
    assert_eq!(parsed_single, vec![TEST_CLEAN_CA_PEM.to_string()]);

    let crlf_single = TEST_CLEAN_CA_PEM.replace('\n', "\r\n");
    let multi = format!("\r\n{crlf_single}\r\n{TEST_SPACE_MITM_CA_PEM}");
    let parsed_multi = split_pem_certificates(&multi).expect("multi cert");
    assert_eq!(
        parsed_multi,
        vec![
            TEST_CLEAN_CA_PEM.to_string(),
            TEST_SPACE_MITM_CA_PEM.to_string(),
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
    // Syntactically valid base64 that is not a valid X.509 certificate rejected.
    let err =
        split_pem_certificates("-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n")
            .unwrap_err();
    assert!(
        err.to_string().contains("valid X.509 certificate"),
        "unexpected error: {err}"
    );
}

#[test]
fn stage_immutable_prebuilt_seed_preserves_bytes_and_writes_schema_v2_metadata() {
    use sha2::{Digest as _, Sha256};

    let tempdir = tempfile::tempdir().expect("tempdir");
    let root_dir = tempdir.path().join("ext4-root");
    fs::create_dir_all(root_dir.join("etc/spaced")).expect("create etc/spaced");
    fs::create_dir_all(root_dir.join("etc/ssl/certs")).expect("create etc/ssl/certs");
    fs::create_dir_all(root_dir.join("usr/local/share/ca-certificates"))
        .expect("create ca-certificates");
    fs::write(root_dir.join("etc/spaced/version"), "0.12.3\n").expect("write guest spaced version");
    fs::write(
        root_dir.join("etc/ssl/certs/ca-certificates.crt"),
        TEST_CLEAN_CA_PEM,
    )
    .expect("write clean ca bundle");

    let source_path = tempdir.path().join("source-seed.ext4");
    create_test_ext4_image(&root_dir, &source_path);
    let payload = fs::read(&source_path).expect("read source rootfs");
    let expected_sha256 = hex::encode(Sha256::digest(&payload));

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

    // With expected_spaced_version = None, guest version comes from /etc/spaced/version inside the image.
    stage_immutable_prebuilt_seed("seed", &prebuilt, &output_dir, "x86_64", None, &fields)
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
fn stage_immutable_prebuilt_seed_rejects_version_mismatch_and_dirty_mitm_baseline() {
    use sha2::{Digest as _, Sha256};

    let fields = execution_binding::legacy_scratch_execution_fields(None);

    // 1. Mismatch between SPACE_SEED_SPACED_VERSION and /etc/spaced/version fails closed.
    let tempdir = tempfile::tempdir().expect("tempdir");
    let root_dir = tempdir.path().join("ext4-version");
    fs::create_dir_all(root_dir.join("etc/spaced")).expect("create etc/spaced");
    fs::write(root_dir.join("etc/spaced/version"), "0.12.3\n").expect("write version");
    let source_path = tempdir.path().join("version.ext4");
    create_test_ext4_image(&root_dir, &source_path);
    let sha256 = hex::encode(Sha256::digest(fs::read(&source_path).expect("read")));
    let prebuilt = PrebuiltSeedConfig {
        rootfs_path: source_path,
        sha256,
        immutable: true,
    };
    let out_mismatch = tempdir.path().join("out-mismatch");
    let err = stage_immutable_prebuilt_seed(
        "seed",
        &prebuilt,
        &out_mismatch,
        "x86_64",
        Some("9.9.9"),
        &fields,
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("does not match"),
        "unexpected error: {err}"
    );
    assert!(!out_mismatch.join("rootfs.ext4").exists());
    assert!(!out_mismatch.join("metadata.json").exists());

    // 2. Dirty space-mitm-root-01.crt file fails closed.
    let dirty_dir = tempdir.path().join("ext4-dirty-file");
    fs::create_dir_all(dirty_dir.join("etc/spaced")).expect("create etc/spaced");
    fs::create_dir_all(dirty_dir.join("usr/local/share/ca-certificates"))
        .expect("create ca-certificates");
    fs::write(dirty_dir.join("etc/spaced/version"), "0.12.3\n").expect("write version");
    fs::write(
        dirty_dir.join("usr/local/share/ca-certificates/space-mitm-root-01.crt"),
        TEST_SPACE_MITM_CA_PEM,
    )
    .expect("write mitm ca file");
    let dirty_file_img = tempdir.path().join("dirty-file.ext4");
    create_test_ext4_image(&dirty_dir, &dirty_file_img);
    let dirty_file_sha = hex::encode(Sha256::digest(fs::read(&dirty_file_img).expect("read")));
    let out_dirty_file = tempdir.path().join("out-dirty-file");
    let err = stage_immutable_prebuilt_seed(
        "seed",
        &PrebuiltSeedConfig {
            rootfs_path: dirty_file_img,
            sha256: dirty_file_sha,
            immutable: true,
        },
        &out_dirty_file,
        "x86_64",
        None,
        &fields,
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("clean trust baseline"),
        "unexpected error: {err}"
    );
    assert!(!out_dirty_file.join("rootfs.ext4").exists());

    // 3. Dirty SPACE MITM cert inside /etc/ssl/certs/ca-certificates.crt fails closed.
    let dirty_bundle_dir = tempdir.path().join("ext4-dirty-bundle");
    fs::create_dir_all(dirty_bundle_dir.join("etc/spaced")).expect("create etc/spaced");
    fs::create_dir_all(dirty_bundle_dir.join("etc/ssl/certs")).expect("create etc/ssl/certs");
    fs::write(dirty_bundle_dir.join("etc/spaced/version"), "0.12.3\n").expect("write version");
    fs::write(
        dirty_bundle_dir.join("etc/ssl/certs/ca-certificates.crt"),
        format!("{TEST_CLEAN_CA_PEM}{TEST_SPACE_MITM_CA_PEM}"),
    )
    .expect("write dirty ca bundle");
    let dirty_bundle_img = tempdir.path().join("dirty-bundle.ext4");
    create_test_ext4_image(&dirty_bundle_dir, &dirty_bundle_img);
    let dirty_bundle_sha = hex::encode(Sha256::digest(fs::read(&dirty_bundle_img).expect("read")));
    let out_dirty_bundle = tempdir.path().join("out-dirty-bundle");
    let err = stage_immutable_prebuilt_seed(
        "seed",
        &PrebuiltSeedConfig {
            rootfs_path: dirty_bundle_img,
            sha256: dirty_bundle_sha,
            immutable: true,
        },
        &out_dirty_bundle,
        "x86_64",
        None,
        &fields,
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("clean trust baseline"),
        "unexpected error: {err}"
    );
    assert!(!out_dirty_bundle.join("rootfs.ext4").exists());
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
        stage_immutable_prebuilt_seed("seed", &prebuilt, &output_dir, "x86_64", None, &fields)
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

#[test]
fn inspect_immutable_prebuilt_seed_accepts_empty_ca_bundle_and_rejects_debugfs_errors() {
    let tempdir = tempfile::tempdir().expect("tempdir");

    // 1. A valid ext4 image with an empty ca-certificates.crt file is accepted.
    let root_dir = tempdir.path().join("ext4-empty-ca");
    fs::create_dir_all(root_dir.join("etc/spaced")).expect("create etc/spaced");
    fs::create_dir_all(root_dir.join("etc/ssl/certs")).expect("create etc/ssl/certs");
    fs::write(root_dir.join("etc/spaced/version"), "0.12.3\n").expect("write version");
    fs::write(root_dir.join("etc/ssl/certs/ca-certificates.crt"), "").expect("write empty ca");
    let empty_ca_img = tempdir.path().join("empty-ca.ext4");
    create_test_ext4_image(&root_dir, &empty_ca_img);
    let version =
        inspect_immutable_prebuilt_seed(&empty_ca_img, Some("0.12.3")).expect("empty CA valid");
    assert_eq!(version, "0.12.3");

    // 2. A corrupt (non-ext4) image fails inspection rather than treating optional paths as absent.
    let corrupt_img = tempdir.path().join("corrupt.ext4");
    fs::write(&corrupt_img, b"not an ext4 filesystem").expect("write corrupt image");
    let err = inspect_immutable_prebuilt_seed(&corrupt_img, None).unwrap_err();
    assert!(
        err.to_string().contains("debugfs stat"),
        "unexpected error: {err}"
    );

    // 3. A debugfs script that fails `cat` with empty stdout and stderr error (exit 0) fails closed.
    let fake_debugfs = tempdir.path().join("fake-debugfs.sh");
    write_executable_script(
        &fake_debugfs,
        r#"#!/bin/sh
req="$2"
printf 'debugfs 1.47.4 (1-Jan-2026)\n' >&2
case "$req" in
  'stat "/etc/spaced/version"')
    printf 'Inode: 12   Type: regular\n'
    ;;
  'cat "/etc/spaced/version"')
    printf '0.12.3\n'
    ;;
  'stat "/usr/local/share/ca-certificates"')
    printf '/usr/local/share/ca-certificates: File not found by ext2_lookup\n' >&2
    ;;
  'stat "/etc/ssl/certs"')
    printf 'Inode: 13   Type: directory\n'
    ;;
  'ls -p "/etc/ssl/certs"')
    printf '/13/040755/0/0/.//\n/14/100644/0/0/ca-certificates.crt/123/\n'
    ;;
  'stat "/etc/ssl/certs/ca-certificates.crt"')
    printf 'Inode: 14   Type: regular\n'
    ;;
  'cat "/etc/ssl/certs/ca-certificates.crt"')
    printf 'cat: Input/output error while reading file\n' >&2
    ;;
esac
exit 0
"#,
    );

    let err = inspect_immutable_prebuilt_seed_with_debugfs(&fake_debugfs, &empty_ca_img, None)
        .unwrap_err();
    assert!(
        err.to_string().contains("Input/output error"),
        "unexpected error: {err}"
    );
}
