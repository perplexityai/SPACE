use super::*;
use std::os::unix::fs::{MetadataExt, PermissionsExt};

fn jail_with_config(slots: u8) -> tempfile::TempDir {
    use pplx_space_cpu_arch::Arch;
    use pplx_space_execution_spec::{GuestOperatingSystem, GuestPlatform, RuntimeKind, VcpuCount};
    use pplx_space_node_runtime_core::boot::{BootSource, GuestBoot, configuration};
    let jail = tempfile::tempdir().unwrap();
    let config = configuration(
        RuntimeKind::Firecracker,
        &GuestBoot {
            guest: GuestPlatform {
                os: GuestOperatingSystem::Linux,
                architecture: Arch::X86_64,
            },
            cpus: VcpuCount::try_from_u32(1).unwrap(),
            memory_mib: std::num::NonZeroU64::new(256).unwrap(),
            guest_cid: std::num::NonZeroU32::new(3).unwrap(),
            tap: "tap0",
            mac: "02:00:00:00:00:01",
            disk_rate: None,
            network_rate: None,
            balloon: None,
            huge_pages: false,
            console: false,
            builder: false,
            source: BootSource::LinuxDirect,
            empty_disk_slots: EmptyDiskSlots::new(slots).unwrap(),
        },
    )
    .unwrap();
    std::fs::write(jail.path().join("vm-config.json"), config).unwrap();
    jail
}

fn names(jail: &Path) -> Vec<String> {
    let mut names: Vec<_> = std::fs::read_dir(jail)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

fn assert_fresh_empty_slots(jail: &Path, count: u8) {
    for index in 0..count {
        let path = jail.join(format!("slot_{index}.img"));
        let metadata = std::fs::symlink_metadata(&path).unwrap();
        assert!(metadata.file_type().is_file(), "{path:?}");
        // The guest sees a zero-capacity disk until a volume replaces the file.
        assert_eq!(metadata.len(), 0, "{path:?}");
        assert_eq!(metadata.nlink(), 1, "{path:?}");
        assert_eq!(metadata.permissions().mode() & 0o7777, 0o600, "{path:?}");
    }
}

#[test]
fn cold_boot_stages_exactly_the_slots_its_config_declares() {
    for slots in [0, 1, 8] {
        let jail = jail_with_config(slots);
        assert_eq!(stage(jail.path(), false).unwrap().count(), slots);
        let mut expected: Vec<_> = (0..slots).map(|i| format!("slot_{i}.img")).collect();
        expected.push("vm-config.json".into());
        expected.sort();
        assert_eq!(names(jail.path()), expected, "{slots} slots");
        assert_fresh_empty_slots(jail.path(), slots);
    }
}

#[test]
fn restore_stages_every_slot_whatever_the_setting() {
    // A restore stages no boot config, and the node's setting cannot shrink
    // the drives an earlier snapshot recorded: every slot is staged, from a
    // snapshot taken without slots, with one, or with all of them.
    let jail = tempfile::tempdir().unwrap();
    assert_eq!(stage(jail.path(), true).unwrap(), EmptyDiskSlots::ALL);
    let expected: Vec<_> = (0..8).map(|i| format!("slot_{i}.img")).collect();
    assert_eq!(names(jail.path()), expected);
    assert_fresh_empty_slots(jail.path(), 8);
}

#[test]
fn staging_never_reuses_or_truncates_an_existing_file() {
    for restore in [false, true] {
        let jail = jail_with_config(2);
        let planted = jail.path().join("slot_1.img");
        std::fs::write(&planted, b"earlier guest").unwrap();
        let error = stage(jail.path(), restore).unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
        assert!(
            error.message().starts_with("stage empty disk slot_1:"),
            "{error}"
        );
        assert_eq!(std::fs::read(&planted).unwrap(), b"earlier guest");
    }
    // A link in a slot's place is never followed.
    let jail = jail_with_config(1);
    let outside = tempfile::NamedTempFile::new().unwrap();
    std::os::unix::fs::symlink(outside.path(), jail.path().join("slot_0.img")).unwrap();
    stage(jail.path(), false).unwrap_err();
    assert_eq!(std::fs::metadata(outside.path()).unwrap().len(), 0);
}

#[test]
fn staging_fails_closed_without_a_valid_jail_or_config() {
    let missing = tempfile::tempdir().unwrap().path().join("absent");
    stage(&missing, true).unwrap_err();

    let jail = tempfile::tempdir().unwrap();
    stage(jail.path(), false).unwrap_err();

    std::fs::write(jail.path().join("vm-config.json"), b"{").unwrap();
    assert_eq!(
        stage(jail.path(), false).unwrap_err().code(),
        tonic::Code::Internal
    );

    std::fs::write(
        jail.path().join("vm-config.json"),
        br#"{"drives":[{"is_root_device":true},{"drive_id":"extra"}]}"#,
    )
    .unwrap();
    assert_eq!(
        stage(jail.path(), false).unwrap_err().code(),
        tonic::Code::FailedPrecondition
    );
    assert_eq!(names(jail.path()), ["vm-config.json"]);
}

#[test]
fn staging_fails_when_the_jail_refuses_new_files() {
    if nix::unistd::geteuid().is_root() {
        // Root ignores directory permissions; the other failures still run.
        return;
    }
    let jail = tempfile::tempdir().unwrap();
    std::fs::set_permissions(jail.path(), std::fs::Permissions::from_mode(0o500)).unwrap();
    let error = stage(jail.path(), true).unwrap_err();
    std::fs::set_permissions(jail.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    assert!(
        error.message().starts_with("stage empty disk slot_0:"),
        "{error}"
    );
    assert!(names(jail.path()).is_empty());
}
