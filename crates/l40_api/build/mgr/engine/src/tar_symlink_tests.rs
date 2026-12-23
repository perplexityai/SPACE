use super::*;

pub(super) fn tar_archive(entries: &[(tar::EntryType, &str, &str)]) -> tempfile::NamedTempFile {
    let archive = tempfile::NamedTempFile::new().expect("archive temp file");
    let mut builder = tar::Builder::new(archive.reopen().expect("reopen archive"));
    for &(kind, path, contents) in entries {
        let mut header = tar::Header::new_gnu();
        header.set_entry_type(kind);
        header.set_mode(0o755);
        // Preserve leading `./` components that append_data would normalize away.
        assert!(path.len() <= 100);
        header.as_mut_bytes()[..path.len()].copy_from_slice(path.as_bytes());
        let data = if kind.is_symlink() || kind.is_hard_link() {
            header.set_link_name(contents).expect("set link target");
            &[][..]
        } else {
            contents.as_bytes()
        };
        header.set_size(data.len() as u64);
        header.set_cksum();
        builder.append(&header, data).expect("append entry");
    }
    builder.finish().expect("finish archive");
    archive
}

#[test]
fn guest_path_join_handles_root_parent() {
    assert_eq!(guest_path_join("/", "payload.whl"), "/payload.whl");
}

#[test]
fn guest_path_join_handles_nested_parent() {
    assert_eq!(
        guest_path_join("/tmp/example_sdk_local/", "payload.whl"),
        "/tmp/example_sdk_local/payload.whl"
    );
}

#[test]
fn guest_copy_finalize_moves_file_to_exact_target() {
    let tempdir = tempfile::tempdir().expect("tempdir");
    let source_dir = tempdir.path().join("stage");
    fs::create_dir(&source_dir).expect("create source dir");
    let source = source_dir.join("example_sdk.whl");
    fs::write(&source, b"wheel bytes").expect("write staged file");
    let target = tempdir
        .path()
        .join("example_sdk_local")
        .join("example_sdk-renamed.whl");

    let command = guest_copy_finalize_command(
        source.to_str().expect("source path utf8"),
        target.to_str().expect("target path utf8"),
    );
    let status = Command::new("bash")
        .args(["-c", &command])
        .status()
        .expect("run finalizer");

    assert!(status.success());
    assert_eq!(fs::read(&target).expect("read target file"), b"wheel bytes");
    assert!(target.is_file());
    assert!(!target.is_dir());
}

#[test]
fn guest_copy_finalize_moves_directory_contents_to_target() {
    let tempdir = tempfile::tempdir().expect("tempdir");
    let source = tempdir.path().join("stage").join("payload");
    fs::create_dir_all(source.join("pkg")).expect("create staged dir");
    fs::write(source.join("pkg").join("__init__.py"), b"").expect("write nested file");
    fs::write(source.join("README.md"), b"readme").expect("write top-level file");
    let target = tempdir.path().join("_read_test_pkg");

    let command = guest_copy_finalize_command(
        source.to_str().expect("source path utf8"),
        target.to_str().expect("target path utf8"),
    );
    let status = Command::new("bash")
        .args(["-c", &command])
        .status()
        .expect("run finalizer");

    assert!(status.success());
    assert_eq!(
        fs::read(target.join("README.md")).expect("read readme"),
        b"readme"
    );
    assert!(target.join("pkg").join("__init__.py").is_file());
    assert!(!target.join("payload").exists());
}

#[test]
fn extract_tar_payload_reports_refusals_as_copy_payload_errors() {
    let archive = tar_archive(&[(tar::EntryType::Symlink, "tree/link", "/etc/passwd")]);
    let staging = tempfile::tempdir().expect("staging dir");

    let error = extract_tar_payload(archive.path(), staging.path(), None).unwrap_err();

    let reason = "tar payload symlink target is absolute: tree/link -> /etc/passwd";
    assert!(matches!(&error, GuestError::CopyPayload(message) if message == reason));
    assert_eq!(error.to_string(), format!("copy payload error: {reason}"));
}
