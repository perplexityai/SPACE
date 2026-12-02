use super::*;

#[test]
fn missing_node_id_file_generates_uuid_v7() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("node-id");

    let (node_id, source) = resolve_node_id_with_env(&path, None).unwrap();
    let persisted = std::fs::read_to_string(&path).unwrap();

    assert_eq!(persisted.trim(), node_id);
    assert_eq!(source, path.display().to_string());
    assert_eq!(node_id.chars().nth(14), Some('7'));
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
