use super::*;
use pplx_space_accounts::{SandboxOwner, UserId};

#[test]
fn only_an_absent_config_uses_defaults() {
    let directory = tempfile::tempdir().unwrap();
    let missing = directory.path().join("absent.toml");
    let defaults = load_from(&missing).unwrap();
    assert_eq!(defaults.max_memory_mib, None);
    assert!(!defaults.hugepages);
    assert_eq!(defaults.balloon_hint_timeout_ms, None);
    assert_eq!(defaults.empty_disk_slots, EmptyDiskSlots::default());
    assert_eq!(
        defaults.disk_io_burst_secs(),
        pplx_space_execution_spec::DEFAULT_DISK_IO_BURST_SECS
    );
    // A directory is an unreadable config even when this test runs as root.
    assert!(matches!(
        load_from(directory.path()),
        Err(ConfigLoadError::Read { .. })
    ));
}

#[test]
fn present_invalid_config_is_never_replaced_with_defaults() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("sandbox.toml");
    for content in [
        "max_memory_mib = [",
        "max_memory_mib = 'large'",
        "max_memory_mib = -1",
        "hugepages = 'true'",
        "disk_io_burst_secs = 0",
        "balloon_hint_timeout_ms = 0",
    ] {
        std::fs::write(&path, content).unwrap();
        let error = load_from(&path).unwrap_err();
        assert!(
            matches!(error, ConfigLoadError::Parse { .. }),
            "{content}: {error}"
        );
        assert!(error.to_string().contains(path.to_str().unwrap()));
    }
    std::fs::write(&path, "max_memory_mib = 0").unwrap();
    assert!(matches!(
        load_from(&path),
        Err(ConfigLoadError::InvalidMemoryCap { .. })
    ));
}

#[test]
fn loaded_cold_start_config_preserves_restore_options_without_rejecting_startup() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("sandbox.toml");
    for (hugepages, restore_supported) in [(false, true), (true, false)] {
        std::fs::write(
            &path,
            format!("max_memory_mib = 4096\nhugepages = {hugepages}"),
        )
        .unwrap();
        let config = load_from(&path).unwrap();
        assert_eq!(config.max_memory_mib, Some(4096));
        assert_eq!(config.hugepages, hugepages);
        assert_eq!(
            config.validate_snapshot_restore().is_ok(),
            restore_supported
        );
    }
}

#[test]
fn balloon_hint_timeout_is_bounded() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("sandbox.toml");
    std::fs::write(&path, "balloon_hint_timeout_ms = 2000").unwrap();
    assert_eq!(
        load_from(&path).unwrap().balloon_hint_timeout_ms,
        NonZeroU32::new(2000)
    );
    std::fs::write(
        &path,
        format!(
            "balloon_hint_timeout_ms = {}",
            MAX_BALLOON_HINT_TIMEOUT_MS + 1
        ),
    )
    .unwrap();
    assert!(matches!(
        load_from(&path),
        Err(ConfigLoadError::InvalidBalloonHintTimeout { .. })
    ));
}

#[test]
fn empty_disk_slots_load_from_zero_to_the_maximum_and_no_further() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("sandbox.toml");
    for count in [0, 1, EmptyDiskSlots::MAX] {
        std::fs::write(&path, format!("empty_disk_slots = {count}")).unwrap();
        assert_eq!(load_from(&path).unwrap().empty_disk_slots.count(), count);
    }
    // A count that is refused never loads as the default or as the maximum.
    for count in [
        (u32::from(EmptyDiskSlots::MAX) + 1).to_string(),
        (u32::from(u8::MAX) + 1).to_string(),
        "-1".to_owned(),
        "'1'".to_owned(),
        "1.0".to_owned(),
    ] {
        std::fs::write(&path, format!("empty_disk_slots = {count}")).unwrap();
        let error = load_from(&path).unwrap_err();
        assert!(
            matches!(error, ConfigLoadError::Parse { .. }),
            "{count}: {error}"
        );
    }
}

/// A cold boot takes the larger of the setting and the count the sandbox
/// booted with before, so a setting that went down, to zero too, takes no
/// slot from a sandbox that had one.
#[test]
fn a_cold_boot_takes_the_larger_of_the_setting_and_the_recorded_count() {
    let slots = |count| EmptyDiskSlots::new(count).unwrap();
    let node = |setting| SandboxConfig {
        empty_disk_slots: slots(setting),
        ..SandboxConfig::default()
    };
    let max = EmptyDiskSlots::MAX;
    for (setting, recorded, booted) in [
        (0, 0, 0),
        (2, 0, 2),
        (0, 3, 3),
        (2, 3, 3),
        (3, 2, 3),
        (3, 3, 3),
        (max, 1, max),
        (1, max, max),
    ] {
        assert_eq!(
            node(setting).cold_boot_empty_disk_slots(
                RuntimeKind::Firecracker,
                &SandboxOwnerKind::Root,
                slots(recorded),
            ),
            slots(booted),
            "setting {setting}, recorded {recorded}"
        );
    }
}

/// The owner kind after `kind`, with a representative for the kinds that hold
/// a value. No wildcard arm: a new kind does not compile until this sweep
/// names it.
fn owner_kind_after(kind: Option<&SandboxOwnerKind>) -> Option<SandboxOwnerKind> {
    match kind {
        None => Some(SandboxOwnerKind::TemplateManager),
        Some(SandboxOwnerKind::TemplateManager) => Some(SandboxOwnerKind::Builder),
        Some(SandboxOwnerKind::Builder) => Some(SandboxOwnerKind::Root),
        Some(SandboxOwnerKind::Root) => Some(SandboxOwnerKind::Deploy),
        Some(SandboxOwnerKind::Deploy) => Some(SandboxOwnerKind::Dev),
        Some(SandboxOwnerKind::Dev) => Some(SandboxOwnerKind::Orphaned),
        Some(SandboxOwnerKind::Orphaned) => Some(SandboxOwner::platform_user(UserId::new()).kind()),
        Some(SandboxOwnerKind::PlatformUser(_)) => {
            Some(SandboxOwner::parse("user").unwrap().kind())
        }
        Some(SandboxOwnerKind::Local(_)) => None,
    }
}

/// Whether the node's setting gives slots to a sandbox of `owner`.
fn the_setting_counts_for(owner: &SandboxOwnerKind) -> bool {
    match owner {
        SandboxOwnerKind::Builder => false,
        SandboxOwnerKind::TemplateManager
        | SandboxOwnerKind::Root
        | SandboxOwnerKind::Deploy
        | SandboxOwnerKind::Dev
        | SandboxOwnerKind::Orphaned
        | SandboxOwnerKind::PlatformUser(_)
        | SandboxOwnerKind::Local(_) => true,
    }
}

/// The setting gives slots to Firecracker sandboxes that are not builders,
/// and to no other, for every owner kind and every runtime. The recorded
/// count is not the setting's to drop.
#[test]
fn the_setting_counts_for_firecracker_sandboxes_that_are_not_builders() {
    let slots = |count| EmptyDiskSlots::new(count).unwrap();
    let node = SandboxConfig {
        empty_disk_slots: slots(2),
        ..SandboxConfig::default()
    };
    // The two kinds that hold a value are the ones the sweep ends with.
    let platform_user = owner_kind_after(Some(&SandboxOwnerKind::Orphaned)).unwrap();
    assert!(matches!(platform_user, SandboxOwnerKind::PlatformUser(_)));
    let local = owner_kind_after(Some(&platform_user)).unwrap();
    assert!(matches!(local, SandboxOwnerKind::Local(_)));

    let owners: Vec<SandboxOwnerKind> =
        std::iter::successors(owner_kind_after(None), |kind| owner_kind_after(Some(kind)))
            .collect();
    assert_eq!(owners.len(), 8);
    for owner in &owners {
        for runtime in RuntimeKind::all() {
            let setting: u8 =
                if runtime == RuntimeKind::Firecracker && the_setting_counts_for(owner) {
                    2
                } else {
                    0
                };
            for (recorded, booted) in [(0, setting), (1, setting.max(1)), (3, 3)] {
                assert_eq!(
                    node.cold_boot_empty_disk_slots(runtime, owner, slots(recorded)),
                    slots(booted),
                    "{runtime:?} {owner:?} recorded {recorded}"
                );
            }
        }
    }
}
