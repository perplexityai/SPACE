use super::*;

#[test]
fn btrfs_parser_returns_every_member_device() {
    let output = r#"Label: 'cache'  uuid: deadbeef
        Total devices 2 FS bytes used 4096
        devid    1 size 100000 used 4096 path /dev/nvme1n1
        devid    2 size 100000 used 4096 path /dev/nvme2n1
    "#;
    assert_eq!(
        linux::parse_btrfs_device_paths(output).unwrap(),
        vec![PathBuf::from("/dev/nvme1n1"), PathBuf::from("/dev/nvme2n1")]
    );
}

#[test]
fn leaf_resolution_unwraps_and_deduplicates_stacked_devices() {
    let root = tempfile::tempdir().unwrap();
    for device in ["253:0", "259:0", "259:1"] {
        std::fs::create_dir_all(root.path().join(device).join("slaves")).unwrap();
    }
    for (name, value) in [("nvme0n1", "259:0"), ("nvme1n1", "259:1")] {
        let slave = root.path().join("253:0/slaves").join(name);
        std::fs::create_dir_all(&slave).unwrap();
        std::fs::write(slave.join("dev"), value).unwrap();
    }

    let mut leaves = BTreeSet::new();
    linux::expand_leaf_devices(
        BlockDevice {
            major: 253,
            minor: 0,
        },
        root.path(),
        &mut BTreeSet::new(),
        &mut leaves,
    )
    .unwrap();

    assert_eq!(
        leaves,
        BTreeSet::from([
            BlockDevice {
                major: 259,
                minor: 0
            },
            BlockDevice {
                major: 259,
                minor: 1
            }
        ])
    );
}
