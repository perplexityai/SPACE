use super::*;

#[test]
fn only_an_absent_config_uses_defaults() {
    let directory = tempfile::tempdir().unwrap();
    let missing = directory.path().join("absent.toml");
    let defaults = load_from(&missing).unwrap();
    assert_eq!(defaults.max_memory_mib, None);
    assert!(!defaults.hugepages);
    assert_eq!(defaults.balloon_hint_timeout_ms, None);
    assert_eq!(defaults.empty_disk_slots.count(), 0);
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
        "empty_disk_slots = 9",
        "empty_disk_slots = 256",
        "empty_disk_slots = -1",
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
fn empty_disk_slots_load_up_to_the_maximum() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("sandbox.toml");
    for slots in [0, 1, 8] {
        std::fs::write(&path, format!("empty_disk_slots = {slots}")).unwrap();
        assert_eq!(load_from(&path).unwrap().empty_disk_slots.count(), slots);
    }
    std::fs::write(&path, "empty_disk_slots = 9").unwrap();
    assert!(
        load_from(&path)
            .unwrap_err()
            .to_string()
            .contains("9 empty disk slots exceed the maximum of 8")
    );
}
