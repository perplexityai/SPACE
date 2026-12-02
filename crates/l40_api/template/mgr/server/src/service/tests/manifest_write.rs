use std::os::unix::fs::PermissionsExt as _;

use super::*;

fn mode(path: &Path) -> u32 {
    std::fs::metadata(path).unwrap().permissions().mode() & 0o7777
}

fn entries(dir: &Path) -> Vec<std::ffi::OsString> {
    let mut names: Vec<_> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    names.sort();
    names
}

/// Asserts `message` is `prefix`, a hyphenated v7 UUID and `suffix`.
fn assert_temporary_uuid(message: &str, prefix: &str, suffix: &str) {
    let uuid = message
        .strip_prefix(prefix)
        .and_then(|rest| rest.strip_suffix(suffix))
        .unwrap_or_else(|| panic!("unexpected message: {message}"));
    let parsed = Uuid::parse_str(uuid).unwrap();
    assert_eq!(parsed.get_version_num(), 7);
    assert_eq!(parsed.hyphenated().to_string(), uuid);
}

#[test]
fn manifest_write_replaces_contents_with_the_mode_a_plain_write_gives() {
    let dir = tempfile::tempdir().unwrap();
    let manifest = dir.path().join("manifest.json");
    std::fs::write(&manifest, b"old").unwrap();

    write_template_manifest_atomic(&manifest, b"new").unwrap();

    assert_eq!(std::fs::read(&manifest).unwrap(), b"new");
    let reference = dir.path().join("reference");
    std::fs::write(&reference, b"").unwrap();
    assert_eq!(mode(&manifest), mode(&reference));
    assert_eq!(entries(dir.path()), ["manifest.json", "reference"]);
}

#[test]
fn manifest_rename_failure_names_the_temporary_file_and_leaves_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let manifest = dir.path().join("manifest.json");
    std::fs::create_dir(&manifest).unwrap();
    std::fs::write(manifest.join("occupant"), b"").unwrap();
    // What a path rename of a file onto this directory reports.
    let probe = dir.path().join("probe");
    std::fs::write(&probe, b"").unwrap();
    let expected = std::fs::rename(&probe, &manifest).unwrap_err().to_string();
    std::fs::remove_file(&probe).unwrap();
    let before = entries(dir.path());

    let status = write_template_manifest_atomic(&manifest, b"new").unwrap_err();

    assert_eq!(status.code(), tonic::Code::Internal);
    assert_temporary_uuid(
        status.message(),
        &format!("rename manifest temp {}.tmp.", manifest.display()),
        &format!(" -> {}: {expected}", manifest.display()),
    );
    assert_eq!(entries(dir.path()), before);
}

#[test]
fn manifest_write_into_an_unusable_parent_names_the_temporary_file() {
    let dir = tempfile::tempdir().unwrap();

    // A missing parent fails to open.
    let missing = dir.path().join("missing");
    let manifest = missing.join("manifest.json");
    // What a path write of a file in this directory reports.
    let expected = std::fs::write(missing.join("probe"), b"")
        .unwrap_err()
        .to_string();

    let status = write_template_manifest_atomic(&manifest, b"new").unwrap_err();

    assert_eq!(status.code(), tonic::Code::Internal);
    assert_temporary_uuid(
        status.message(),
        &format!("write manifest temp {}.tmp.", manifest.display()),
        &format!(": {expected}"),
    );
    assert!(!missing.exists());

    // A regular file opens as the parent, so the failure comes after it.
    let file = dir.path().join("file");
    std::fs::write(&file, b"bytes").unwrap();
    let manifest = file.join("manifest.json");
    // What a path write of a file under this one reports.
    let expected = std::fs::write(file.join("probe"), b"")
        .unwrap_err()
        .to_string();
    let before = entries(dir.path());

    let status = write_template_manifest_atomic(&manifest, b"new").unwrap_err();

    assert_eq!(status.code(), tonic::Code::Internal);
    assert_temporary_uuid(
        status.message(),
        &format!("write manifest temp {}.tmp.", manifest.display()),
        &format!(": {expected}"),
    );
    assert_eq!(std::fs::read(&file).unwrap(), b"bytes");
    assert_eq!(entries(dir.path()), before);
}
