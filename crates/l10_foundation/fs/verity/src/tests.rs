use super::*;
use pplx_space_content_digest::Digest;

/// Sealing tests require an explicitly disposable btrfs filesystem and root
/// for authenticated inode linking. CI must never count an unsupported skip.
fn verity_test_directory() -> Option<tempfile::TempDir> {
    if !pplx_space_test_env::root_or_skip("test fs-verity and authenticated inode links") {
        return None;
    }
    let Some(root) = std::env::var_os("SPACE_NOCOW_TEST_BTRFS_DIR") else {
        let required = std::env::var_os(pplx_space_test_env::REQUIRE_TEST_PRIVILEGE)
            .is_some_and(|value| !value.is_empty() && value != "0");
        assert!(
            !required,
            "CI must provide the disposable btrfs fixture for fs-verity tests"
        );
        eprintln!("SKIPPED: set SPACE_NOCOW_TEST_BTRFS_DIR to a disposable btrfs directory");
        return None;
    };
    Some(tempfile::tempdir_in(root).unwrap())
}

#[test]
fn unsealed_files_cannot_be_used_as_authenticated_inputs() {
    let file = tempfile::tempfile().unwrap();
    let expected = VerityDigest::new(Digest::sha256([0; 32]));
    assert!(matches!(
        check(&file, expected),
        Err(VerityError::Unsealed | VerityError::Unsupported)
    ));
}

#[test]
fn compute_digests_matches_kernel_fixture_and_merkle_boundaries() {
    let empty = compute_digests([].as_slice()).unwrap();
    let e_sha = "sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
    assert_eq!(empty.content_digest.to_string(), e_sha);
    let (fix, v, nb) = (
        b"immutable fixture\n".to_vec(),
        |n, b| vec![b; n],
        129 * 4096 + 17,
    );
    let inputs = [fix, vec![], v(4096, 0x5a), v(4097, 0x5a), v(nb, 0xa5)];
    let hexes = [
        "538890f3b0728ca40aa86c811bb2e4626e4efa4fb68e9248ee4339bf4d6746d7",
        "3d248ca542a24fc62d1c43b916eae5016878e2533c88238480b26128a1f1af95",
        "dae733f4cb5a63767cb1041a2bd774ca90c91dfd490554e5edab17886d474600",
        "d2619d9db529bfcc1b0179d7f22a3275ef40456580ebd246fb1c0faa70cc1f6c",
        "ce2a93c2bf0fad254af4b3afc1525ffe9148efbdfcd5b7f7a88ef50b04dcde95",
    ];
    for (bytes, hex) in inputs.into_iter().zip(hexes) {
        let d = compute_digests(bytes.as_slice()).unwrap();
        assert_eq!(d.size, bytes.len() as u64);
        assert_eq!(d.verity_digest.to_string(), format!("sha256:{hex}"));
    }
}

#[test]
fn sealing_preserves_links_and_checks_the_actual_inode() {
    use std::io::Read;
    use std::os::unix::fs::MetadataExt;
    let Some(directory) = verity_test_directory() else {
        return;
    };
    let filesystem = File::open(directory.path()).unwrap();
    assert!(
        filesystem_has_verity_api(&filesystem)
            .expect("privileged btrfs lane must expose verity ioctls")
    );
    assert!(
        std::fs::read_dir(directory.path())
            .unwrap()
            .next()
            .is_none(),
        "capability detection must not create probe files"
    );
    let source = directory.path().join("source");
    std::fs::write(&source, b"immutable fixture\n").unwrap();
    let file = open_readonly(&source).unwrap();
    let expected: VerityDigest =
        "sha256:538890f3b0728ca40aa86c811bb2e4626e4efa4fb68e9248ee4339bf4d6746d7"
            .parse()
            .unwrap();
    let inode = file.metadata().unwrap().ino();
    seal(&file, expected).expect("privileged btrfs lane must support fs-verity");
    assert_eq!(file.metadata().unwrap().ino(), inode);
    assert_eq!(measure(&file).unwrap(), expected);
    let multi_source = directory.path().join("multi");
    std::fs::write(&multi_source, vec![0xa5_u8; 129 * 4096 + 17]).unwrap();
    let multi_file = open_readonly(&multi_source).unwrap();
    let hex = "sha256:ce2a93c2bf0fad254af4b3afc1525ffe9148efbdfcd5b7f7a88ef50b04dcde95";
    let expected_multi: VerityDigest = hex.parse().unwrap();
    seal(&multi_file, expected_multi).unwrap();
    assert_eq!(measure(&multi_file).unwrap(), expected_multi);
    assert_eq!(
        File::options()
            .write(true)
            .open(&source)
            .unwrap_err()
            .raw_os_error(),
        Some(libc::EPERM)
    );
    let wrong = VerityDigest::new(Digest::sha256([0; 32]));
    assert!(matches!(
        SealedFile::open(&source, wrong),
        Err(VerityError::Mismatch { .. })
    ));
    let original = SealedFile::open(&source, expected).unwrap();
    let moved = directory.path().join("moved");
    std::fs::rename(&source, &moved).unwrap();
    std::fs::write(&source, b"untrusted replacement").unwrap();
    assert!(matches!(
        SealedFile::open(&source, expected),
        Err(VerityError::Unsealed)
    ));
    #[cfg(target_os = "linux")]
    if file.metadata().unwrap().uid() == 0 {
        let linked = directory.path().join("linked");
        original.link_to(&linked).unwrap();
        assert_eq!(std::fs::metadata(&linked).unwrap().ino(), inode);
        SealedFile::open(&linked, expected).unwrap();
    }
    let mut content = Vec::new();
    original
        .file()
        .try_clone()
        .unwrap()
        .read_to_end(&mut content)
        .unwrap();
    assert_eq!(content, b"immutable fixture\n");
    let copy = directory.path().join("copy");
    std::fs::copy(moved, &copy).unwrap();
    assert!(matches!(
        SealedFile::open(&copy, expected),
        Err(VerityError::Unsealed)
    ));
}
