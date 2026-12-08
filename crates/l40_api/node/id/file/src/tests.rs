use super::*;

use std::os::unix::fs::PermissionsExt as _;

fn mode(path: &Path) -> u32 {
    std::fs::metadata(path).unwrap().permissions().mode() & 0o7777
}

fn names(directory: &Path) -> Vec<std::ffi::OsString> {
    let mut names: Vec<_> = std::fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    names.sort();
    names
}

#[test]
fn missing_node_id_file_generates_uuid_v7() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("node-id");

    let (node_id, source) = resolve_node_id_with_env(&path, None).unwrap();
    let persisted = std::fs::read_to_string(&path).unwrap();

    assert_eq!(persisted.trim(), node_id);
    assert_eq!(source, path.display().to_string());
    assert_eq!(node_id.chars().nth(14), Some('7'));
    // The mode `std::fs::write` creates a file with: 0o666 less the umask.
    let reference = dir.path().join("reference");
    std::fs::write(&reference, "").unwrap();
    assert_eq!(mode(&path), mode(&reference));
}

#[test]
fn existing_node_id_file_is_reused() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("node-id");
    let expected = uuid::Uuid::now_v7();
    std::fs::write(&path, format!("  {expected}\n")).unwrap();

    let (node_id, source) = resolve_node_id_with_env(&path, None).unwrap();

    assert_eq!(node_id, expected.to_string());
    assert_eq!(source, path.display().to_string());
}

#[test]
fn empty_node_id_file_is_replaced() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("node-id");
    std::fs::write(&path, "\n").unwrap();

    let (node_id, source) = resolve_node_id_with_env(&path, None).unwrap();
    let persisted = std::fs::read_to_string(&path).unwrap();

    assert_eq!(persisted.trim(), node_id);
    assert_eq!(source, path.display().to_string());
    assert_eq!(node_id.chars().nth(14), Some('7'));
}

#[test]
fn invalid_node_id_file_fails() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("node-id");
    std::fs::write(&path, "not-a-uuid\n").unwrap();

    let err = resolve_node_id_with_env(&path, None).unwrap_err();

    assert!(err.to_string().contains("invalid node-id"));
}

#[test]
fn env_node_id_takes_precedence_over_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("node-id");
    std::fs::write(&path, "not-a-uuid\n").unwrap();

    let (node_id, source) =
        resolve_node_id_with_env(&path, Some("  ip-192-0-2-94.ec2.internal\n".to_string()))
            .unwrap();

    assert_eq!(node_id, "ip-192-0-2-94.ec2.internal");
    assert_eq!(source, SPACE_NODE_ID_ENV);
}

#[test]
fn write_after_atomic_failure_shows_the_failed_steps_cause() {
    let path = PathBuf::from("/x/node-id");
    let err = NodeIdError::WriteAfterAtomicFailure {
        path: path.clone(),
        atomic_error: Box::new(NodeIdError::Replace {
            path,
            source: std::io::Error::other("rename refused"),
        }),
        source: std::io::Error::other("write refused"),
    };

    assert_eq!(
        err.to_string(),
        "failed to write node-id at /x/node-id after atomic write failed \
         (failed to replace node-id at /x/node-id: rename refused)"
    );
    assert_eq!(
        std::error::Error::source(&err).map(ToString::to_string),
        Some("write refused".to_string())
    );
}

#[test]
fn a_failed_rename_is_a_replace_failure_and_leaves_no_temporary_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("node-id");
    std::fs::create_dir(&path).unwrap();
    std::fs::write(path.join("entry"), "").unwrap();
    // What std returns for the same pair: a regular file renamed over this
    // non-empty directory, then a plain write to the directory.
    let file = dir.path().join("file");
    std::fs::write(&file, "").unwrap();
    let rename_error = std::fs::rename(&file, &path).unwrap_err();
    std::fs::remove_file(&file).unwrap();
    let write_error = std::fs::write(&path, "").unwrap_err();

    let err = write_node_id(&path, NodeId::new()).unwrap_err();

    let shown = path.display();
    assert_eq!(
        err.to_string(),
        format!(
            "failed to write node-id at {shown} after atomic write failed \
             (failed to replace node-id at {shown}: {rename_error})"
        )
    );
    assert_eq!(
        std::error::Error::source(&err).map(ToString::to_string),
        Some(write_error.to_string())
    );
    assert_eq!(names(dir.path()), ["node-id"]);
}

#[test]
fn a_directory_at_the_temporary_name_fails_the_write_unless_the_file_exists() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("node-id");
    let temporary = path.with_extension(format!("{}.tmp", std::process::id()));
    std::fs::create_dir(&temporary).unwrap();

    // Assert the variant and path only: the cause differs by platform.
    let err = resolve_node_id_with_env(&path, None).unwrap_err();
    assert!(
        matches!(&err, NodeIdError::WriteTemporary { path: failed, .. } if *failed == temporary),
        "{err:?}"
    );

    std::fs::write(&path, "\n").unwrap();
    let (node_id, _) = resolve_node_id_with_env(&path, None).unwrap();
    assert_eq!(
        std::fs::read_to_string(&path).unwrap(),
        format!("{node_id}\n")
    );
}
