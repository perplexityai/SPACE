use super::*;

#[test]
fn cgroup_kill_request_writes_kernel_trigger_when_available() {
    let root = tempfile::tempdir().unwrap();
    let kill_file = root.path().join("cgroup.kill");
    fs::write(&kill_file, "").unwrap();

    assert!(request_cgroup_kill(root.path()));
    assert_eq!(fs::read_to_string(kill_file).unwrap(), "1");
}

#[test]
fn cgroup_kill_request_falls_back_when_kernel_trigger_is_absent() {
    let root = tempfile::tempdir().unwrap();

    assert!(!request_cgroup_kill(root.path()));
}
