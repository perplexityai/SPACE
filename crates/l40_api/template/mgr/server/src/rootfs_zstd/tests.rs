use super::*;

/// The wrapper hands the caller's expected digest to the codec, so bytes
/// that disagree with it are never published.
#[test]
fn decompress_rootfs_refuses_bytes_that_disagree_with_the_expected_digest() {
    let temp = tempfile::tempdir().unwrap();
    let rootfs = rootfs_path(temp.path());
    let compressed = compressed_rootfs_path(temp.path());
    let bytes = b"rootfs bytes the expected digest does not describe";
    std::fs::write(&rootfs, bytes).unwrap();
    compress_rootfs(
        &rootfs,
        &compressed,
        crate::file_reader::TemplateReadMode::Ordinary,
    )
    .unwrap();
    std::fs::remove_file(&rootfs).unwrap();
    let expected = format!("blake3:{}", "1".repeat(64));

    let err = decompress_rootfs(
        &compressed,
        &rootfs,
        Some(&expected),
        crate::rootfs_backing::RootfsBackingPolicy::Inherit,
    )
    .unwrap_err();

    let actual_digest = format!("blake3:{}", blake3::hash(bytes));
    assert!(
        matches!(
            &err,
            RootfsZstdError::ExpandedDigestMismatch { expected: e, actual }
                if *e == expected && *actual == actual_digest
        ),
        "{err}"
    );
    assert!(!rootfs.exists(), "mismatching bytes must not be published");
    let remaining: Vec<_> = std::fs::read_dir(temp.path())
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    assert_eq!(
        remaining,
        [std::ffi::OsString::from(TEMPLATE_ROOTFS_ZSTD_FILE)],
        "only the compressed input may remain"
    );
}

/// The wrapper hands a malformed expected digest to the codec, which rejects
/// it before creating any output.
#[test]
fn decompress_rootfs_rejects_a_malformed_expected_digest_before_creating_output() {
    let temp = tempfile::tempdir().unwrap();
    let rootfs = rootfs_path(temp.path());
    let compressed = compressed_rootfs_path(temp.path());
    std::fs::write(&rootfs, b"abc").unwrap();
    compress_rootfs(
        &rootfs,
        &compressed,
        crate::file_reader::TemplateReadMode::Ordinary,
    )
    .unwrap();
    std::fs::remove_file(&rootfs).unwrap();

    for expected in ["md5:abc", "blake3:abc"] {
        let result = decompress_rootfs(
            &compressed,
            &rootfs,
            Some(expected),
            crate::rootfs_backing::RootfsBackingPolicy::Inherit,
        );

        assert!(
            matches!(result, Err(RootfsZstdError::InvalidDigest(_))),
            "{expected}: {result:?}"
        );
        assert!(!rootfs.exists(), "{expected}: nothing may be published");
        let remaining: Vec<_> = std::fs::read_dir(temp.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(
            remaining,
            [std::ffi::OsString::from(TEMPLATE_ROOTFS_ZSTD_FILE)],
            "{expected}: only the compressed input may remain"
        );
    }
}
