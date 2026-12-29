use super::*;
use std::io::{Read, Seek, SeekFrom};
use std::os::unix::fs::{MetadataExt, PermissionsExt};

const MAX: u8 = EmptyDiskSlots::MAX;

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
        // Each slot is a 1 MiB sparse placeholder until a disk takes its place.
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
    for count in [0, 1, MAX] {
        assert_eq!(
            requested(RuntimeKind::Firecracker, count.into()).unwrap(),
            slots(count)
        );
    }
    let over = u32::from(MAX) + 1;
    for count in [over, 256, 256 + u32::from(MAX), u32::MAX] {
        let error = requested(RuntimeKind::Firecracker, count).unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument, "{count}");
        assert_eq!(
            error.message(),
            format!("{count} empty disk slots exceed the maximum of {MAX}")
        );
    }
    for runtime in [RuntimeKind::CloudHypervisor, RuntimeKind::Gvisor] {
        assert_eq!(requested(runtime, 0).unwrap(), EmptyDiskSlots::default());
        let error = requested(runtime, 1).unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument, "{runtime}");
        assert_eq!(
            error.message(),
            format!("empty disk slots need Firecracker, not {runtime}")
        );
    }
}

#[test]
fn zero_slots_touch_nothing() {
    // No jail directory: zero never opens it.
    let missing = tempfile::tempdir().unwrap().path().join("absent");
    stage(&missing, EmptyDiskSlots::default()).unwrap();
    assert!(!missing.exists());

    let jail = tempfile::tempdir().unwrap();
    std::fs::write(jail.path().join("vm-config.json"), b"{").unwrap();
    stage(jail.path(), EmptyDiskSlots::default()).unwrap();
    assert_eq!(names(jail.path()), ["vm-config.json"]);
}

#[test]
fn stages_exactly_the_requested_slots() {
    for count in [1, 2, MAX] {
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
    assert_eq!(names(jail.path()), ["slot_1.img"]);

    // A link in a slot's place is never followed, and it is not this call's
    // to remove.
    let jail = tempfile::tempdir().unwrap();
    let outside = tempfile::NamedTempFile::new().unwrap();
    let link = jail.path().join("slot_0.img");
    std::os::unix::fs::symlink(outside.path(), &link).unwrap();
    stage(jail.path(), slots(1)).unwrap_err();
    assert_eq!(std::fs::metadata(outside.path()).unwrap().len(), 0);
    assert!(std::fs::symlink_metadata(&link).unwrap().is_symlink());
}

#[test]
fn a_failed_staging_leaves_the_jail_as_it_was() {
    // The last slot cannot be created: the slots before it go again, and
    // what was in the jail before stays.
    let jail = tempfile::tempdir().unwrap();
    std::fs::write(jail.path().join("vm-config.json"), b"{").unwrap();
    let last = MAX - 1;
    let in_the_way = jail.path().join(format!("slot_{last}.img"));
    std::fs::create_dir(&in_the_way).unwrap();
    std::fs::write(in_the_way.join("kept"), b"kept").unwrap();
    let error = stage(jail.path(), slots(MAX)).unwrap_err();
    assert!(
        error
            .message()
            .starts_with(&format!("stage empty disk slot_{last}:")),
        "{error}"
    );
    assert!(!error.message().contains("could not remove"), "{error}");
    assert_eq!(
        names(jail.path()),
        [format!("slot_{last}.img"), "vm-config.json".to_owned()]
    );
    assert_eq!(std::fs::read(in_the_way.join("kept")).unwrap(), b"kept");
    assert_eq!(
        std::fs::read(jail.path().join("vm-config.json")).unwrap(),
        b"{"
    );

    // A slot that is created but cannot be sized goes too.
    let jail = tempfile::tempdir().unwrap();
    let error = stage_with(jail.path(), slots(2), u64::MAX, remove).unwrap_err();
    assert_eq!(error.code(), tonic::Code::Internal);
    assert!(
        error.message().starts_with("stage empty disk slot_0:"),
        "{error}"
    );
    assert!(names(jail.path()).is_empty());
}

#[test]
fn a_slot_that_cannot_be_removed_is_named_and_the_next_launch_rebuilds_the_jail() {
    let parent = tempfile::tempdir().unwrap();
    let jail = parent.path().join("root");
    std::fs::create_dir(&jail).unwrap();
    std::fs::create_dir(jail.join("slot_1.img")).unwrap();
    let error = stage_with(&jail, slots(2), EmptyDiskSlot::BYTES, |_, _| {
        Err(nix::errno::Errno::EIO)
    })
    .unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
    assert!(
        error.message().starts_with("stage empty disk slot_1:"),
        "{error}"
    );
    assert!(
        error
            .message()
            .ends_with("; could not remove slot_0.img (EIO: I/O error)"),
        "{error}"
    );
    assert_eq!(names(&jail), slot_names(2));

    // The same jail is what a node that died between two slots leaves. The
    // leftover is refused, not reused, until the jail is rebuilt.
    std::fs::remove_dir(jail.join("slot_1.img")).unwrap();
    let error = stage(&jail, slots(2)).unwrap_err();
    assert!(
        error.message().starts_with("stage empty disk slot_0:"),
        "{error}"
    );
    assert_eq!(names(&jail), ["slot_0.img"]);

    // Every launch removes the stale jail and creates it again before staging.
    let root = jail.to_str().unwrap();
    super::super::cleanup_helpers::cleanup_jail_root(root, |_| Ok(false), || Ok(Vec::new()))
        .unwrap();
    std::fs::create_dir_all(&jail).unwrap();
    stage(&jail, slots(2)).unwrap();
    assert_eq!(names(&jail), slot_names(2));
    assert_fresh_empty_slots(&jail, 2);
}

#[test]
fn staging_fails_closed_without_a_jail() {
    let parent = tempfile::tempdir().unwrap();
    let missing = parent.path().join("absent");
    stage(&missing, slots(1)).unwrap_err();
    assert!(names(parent.path()).is_empty());
}
