use super::*;

#[test]
fn populated_flag_reflects_cgroup_events() {
    let root = tempfile::tempdir().unwrap();
    let cgroup_path = root.path().join("cgroup");
    assert!(cgroup_is_quiescent(&cgroup_path).unwrap());
    fs::create_dir(&cgroup_path).unwrap();

    // Legacy best-effort enumeration ignores missing events; mutation authority must not.
    assert_eq!(
        cgroup_is_quiescent(&cgroup_path).unwrap_err().kind(),
        std::io::ErrorKind::NotFound
    );
    assert!(!cgroup_populated(&cgroup_path));
    assert_eq!(
        read_cgroup_populated(&cgroup_path).unwrap_err().kind(),
        std::io::ErrorKind::NotFound
    );

    fs::write(cgroup_path.join("cgroup.events"), "populated 1\nfrozen 0\n").unwrap();
    assert!(cgroup_populated(&cgroup_path));
    assert!(read_cgroup_populated(&cgroup_path).unwrap());
    assert!(!cgroup_is_quiescent(&cgroup_path).unwrap());

    fs::write(cgroup_path.join("cgroup.events"), "populated 0\nfrozen 0\n").unwrap();
    assert!(!cgroup_populated(&cgroup_path));
    assert!(!read_cgroup_populated(&cgroup_path).unwrap());
    assert!(cgroup_is_quiescent(&cgroup_path).unwrap());
    fs::write(cgroup_path.join("cgroup.events"), "populated unknown\n").unwrap();
    assert_eq!(
        cgroup_is_quiescent(&cgroup_path).unwrap_err().kind(),
        std::io::ErrorKind::InvalidData
    );
    assert_eq!(
        read_cgroup_populated(&cgroup_path).unwrap_err().kind(),
        std::io::ErrorKind::InvalidData
    );
}

#[test]
fn fallible_process_reader_preserves_cgroup_read_errors() {
    let root = tempfile::tempdir().unwrap();
    let error = cgroup_process_ids_result(&root.path().join("missing"))
        .expect_err("attestation must distinguish an unreadable cgroup from empty membership");
    assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
}

#[test]
fn task_ids_skip_lines_that_are_not_ids() {
    let root = tempfile::tempdir().unwrap();
    fs::write(root.path().join("cgroup.threads"), "12\nx\n 34 \n").unwrap();
    assert_eq!(
        cgroup_task_ids_result(root.path(), "cgroup.threads").unwrap(),
        [12, 34]
    );
}

#[test]
fn dying_descendants_come_from_cgroup_stat() {
    let dir = tempfile::tempdir().unwrap();
    assert_eq!(
        read_nr_dying_descendants(dir.path()).unwrap_err().kind(),
        std::io::ErrorKind::NotFound
    );
    std::fs::write(
        dir.path().join("cgroup.stat"),
        "nr_descendants 4\nnr_dying_descendants 37\n",
    )
    .unwrap();
    assert_eq!(read_nr_dying_descendants(dir.path()).unwrap(), Some(37));
    std::fs::write(dir.path().join("cgroup.stat"), "nr_descendants 4\n").unwrap();
    assert_eq!(read_nr_dying_descendants(dir.path()).unwrap(), None);
}
