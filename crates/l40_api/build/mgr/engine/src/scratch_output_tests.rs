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
        }
    );
}

