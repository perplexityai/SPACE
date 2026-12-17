use super::*;
use std::io::{Read, Seek, SeekFrom};
use std::os::unix::fs::{MetadataExt, PermissionsExt};

fn slots(count: u8) -> EmptyDiskSlots {
    EmptyDiskSlots::new(count).unwrap()
}

fn names(jail: &Path) -> Vec<String> {
    let mut names: Vec<_> = std::fs::read_dir(jail)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

fn slot_names(count: u8) -> Vec<String> {
    (0..count).map(|i| format!("slot_{i}.img")).collect()
}

fn assert_fresh_empty_slots(jail: &Path, count: u8) {
    for name in slot_names(count) {
        let path = jail.join(name);
        let metadata = std::fs::symlink_metadata(&path).unwrap();
        assert!(metadata.file_type().is_file(), "{path:?}");
        // Each slot is a 1 MiB sparse placeholder until a volume replaces the file.
        assert_eq!(metadata.len(), 1024 * 1024, "{path:?}");
        let mut file = std::fs::File::open(&path).unwrap();
        let mut first = [1u8; 1];
        file.read_exact(&mut first).unwrap();
        assert_eq!(first, [0], "{path:?}");
        file.seek(SeekFrom::Start(1024 * 1024 - 1)).unwrap();
        let mut last = [1u8; 1];
        file.read_exact(&mut last).unwrap();
        assert_eq!(last, [0], "{path:?}");
        assert_eq!(metadata.nlink(), 1, "{path:?}");
        assert_eq!(metadata.permissions().mode() & 0o7777, 0o600, "{path:?}");
    }
}

#[test]
fn requested_slots_are_bounded_and_firecracker_only() {
    for count in [0, 1, 8] {
        assert_eq!(
            requested(RuntimeKind::Firecracker, count.into()).unwrap(),
            slots(count)
        );
    }
    for count in [9, 256, 264, u32::MAX] {
        let error = requested(RuntimeKind::Firecracker, count).unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument, "{count}");
    }
    for runtime in [RuntimeKind::CloudHypervisor, RuntimeKind::Gvisor] {
        assert_eq!(requested(runtime, 0).unwrap(), EmptyDiskSlots::default());
        assert_eq!(
            requested(runtime, 1).unwrap_err().code(),
            tonic::Code::InvalidArgument,
            "{runtime}"
        );
    }
}

#[test]
fn zero_slots_touch_nothing() {
    // No jail directory, no config: zero never opens either.
    let missing = tempfile::tempdir().unwrap().path().join("absent");
    stage(&missing, EmptyDiskSlots::default()).unwrap();
    assert!(!missing.exists());

    // A config that declares slots is not read back.
    let jail = tempfile::tempdir().unwrap();
    std::fs::write(jail.path().join("vm-config.json"), b"{").unwrap();
    stage(jail.path(), EmptyDiskSlots::default()).unwrap();
    assert_eq!(names(jail.path()), ["vm-config.json"]);
}

#[test]
fn stages_exactly_the_requested_slots_without_reading_a_config() {
    for count in [1, 2, 8] {
        let jail = tempfile::tempdir().unwrap();
        stage(jail.path(), slots(count)).unwrap();
        assert_eq!(names(jail.path()), slot_names(count), "{count} slots");
        assert_fresh_empty_slots(jail.path(), count);
    }
}

#[test]
fn staging_never_reuses_or_truncates_an_existing_file() {
    let jail = tempfile::tempdir().unwrap();
    let planted = jail.path().join("slot_1.img");
    std::fs::write(&planted, b"earlier guest").unwrap();
    let error = stage(jail.path(), slots(2)).unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
    assert!(
        error.message().starts_with("stage empty disk slot_1:"),
        "{error}"
    );
    assert_eq!(std::fs::read(&planted).unwrap(), b"earlier guest");

    // A link in a slot's place is never followed.
    let jail = tempfile::tempdir().unwrap();
    let outside = tempfile::NamedTempFile::new().unwrap();
    std::os::unix::fs::symlink(outside.path(), jail.path().join("slot_0.img")).unwrap();
    stage(jail.path(), slots(1)).unwrap_err();
    assert_eq!(std::fs::metadata(outside.path()).unwrap().len(), 0);
}

#[test]
fn a_partial_failure_leaves_a_jail_the_next_launch_rebuilds_cleanly() {
    let parent = tempfile::tempdir().unwrap();
    let jail = parent.path().join("root");
    std::fs::create_dir(&jail).unwrap();
    std::fs::create_dir(jail.join("slot_2.img")).unwrap();
    stage(&jail, slots(4)).unwrap_err();
    // The slots before the failure stay until the jail is removed.
    assert_eq!(names(&jail), slot_names(3));

    // Every launch removes the stale jail and creates it again before staging.
    let root = jail.to_str().unwrap();
    super::super::cleanup_helpers::cleanup_jail_root(root, |_| Ok(false), || Ok(Vec::new()))
        .unwrap();
    std::fs::create_dir_all(&jail).unwrap();
    stage(&jail, slots(4)).unwrap();
    assert_eq!(names(&jail), slot_names(4));
    assert_fresh_empty_slots(&jail, 4);
}

#[test]
fn staging_fails_closed_without_a_jail() {
    let missing = tempfile::tempdir().unwrap().path().join("absent");
    stage(&missing, slots(1)).unwrap_err();
}

#[test]
fn staging_fails_when_the_jail_refuses_new_files() {
    if nix::unistd::geteuid().is_root() {
        // Root ignores directory permissions; the other failures still run.
        return;
    }
    let jail = tempfile::tempdir().unwrap();
    std::fs::set_permissions(jail.path(), std::fs::Permissions::from_mode(0o500)).unwrap();
    let error = stage(jail.path(), slots(1)).unwrap_err();
    std::fs::set_permissions(jail.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    assert!(
        error.message().starts_with("stage empty disk slot_0:"),
        "{error}"
    );
    assert!(names(jail.path()).is_empty());
}

#[test]
fn staging_reports_internal_error_when_slot_sizing_fails() {
    let jail = tempfile::tempdir().unwrap();
    let error = stage_with_size(jail.path(), slots(1), u64::MAX).unwrap_err();
    assert_eq!(error.code(), tonic::Code::Internal);
    assert!(
        error.message().starts_with("stage empty disk slot_0:"),
        "{error}"
    );
}
