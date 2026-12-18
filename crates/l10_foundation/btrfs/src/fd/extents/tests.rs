use super::accounting::*;
use super::*;

fn item(generation: u64, kind: u8, disk_bytenr: u64, num_bytes: u64) -> Vec<u8> {
    let mut item = Vec::new();
    item.extend(generation.to_le_bytes());
    item.extend(num_bytes.to_le_bytes()); // ram_bytes
    item.extend([0, 0, 0, 0, kind]); // compression, encryption, other_encoding, type
    if kind != FILE_EXTENT_INLINE {
        item.extend(disk_bytenr.to_le_bytes());
        item.extend(num_bytes.to_le_bytes()); // disk_num_bytes
        item.extend(0u64.to_le_bytes()); // offset
        item.extend(num_bytes.to_le_bytes());
    }
    item
}

#[test]
fn accounting_attributes_bytes_by_generation_and_skips_holes() {
    let mut accounting = Accounting::new(10);
    for extent in [
        item(9, FILE_EXTENT_REG, 4096, 100),     // inherited
        item(10, FILE_EXTENT_REG, 8192, 20),     // written in the origin transaction
        item(11, FILE_EXTENT_PREALLOC, 9000, 3), // allocated here
        item(12, FILE_EXTENT_REG, 0, 1_000),     // hole
        item(12, FILE_EXTENT_INLINE, 0, 7),
    ] {
        accounting.add(&extent).unwrap();
    }
    assert_eq!(
        accounting.bytes,
        ExtentBytes {
            referenced: 130,
            written: 30,
        }
    );
    assert!(
        accounting
            .add(&item(12, FILE_EXTENT_REG, 1, 1)[..40])
            .is_err()
    );
    assert!(accounting.add(&item(12, 3, 1, 1)).is_err());
}

/// The design rests on kernel behavior: a reflink copies the source's extent
/// generation and a snapshot shares its items, so neither counts as written.
#[test]
fn reflinked_and_snapshotted_bytes_are_inherited_not_written() {
    use std::os::fd::AsRawFd;
    use std::os::unix::fs::FileExt;

    let Some(root) = std::env::var_os("SPACE_NOCOW_TEST_BTRFS_DIR") else {
        assert!(
            std::env::var_os("CI").is_none(),
            "CI requires the btrfs fixture"
        );
        eprintln!("requires SPACE_NOCOW_TEST_BTRFS_DIR on a disposable btrfs filesystem");
        return;
    };
    assert!(nix::unistd::geteuid().is_root());
    let temp = tempfile::tempdir_in(root).unwrap();
    struct Cleanup<'a>(&'a std::path::Path);
    impl Drop for Cleanup<'_> {
        fn drop(&mut self) {
            for name in ["snapshot", "instance", "template"] {
                if let Err(error) = crate::force_delete_subvolume_if_present(&self.0.join(name)) {
                    eprintln!("btrfs test cleanup failed: {error}");
                }
            }
        }
    }
    let _cleanup = Cleanup(temp.path());
    let parent = File::open(temp.path()).unwrap();
    let deadline = || Instant::now() + std::time::Duration::from_secs(10);
    let measure = |path: &str| {
        extent_bytes(&File::open(temp.path().join(path)).unwrap(), deadline()).unwrap()
    };
    let base_len = 1024 * 1024;

    super::super::create_subvolume(&parent, "template".as_ref()).unwrap();
    std::fs::write(temp.path().join("template/rootfs"), vec![0x5a; base_len]).unwrap();
    // Commit, so the clone below cannot share the base's transaction.
    // SAFETY: syncfs only reads the live descriptor.
    assert_eq!(unsafe { libc::syncfs(parent.as_raw_fd()) }, 0);

    super::super::create_subvolume(&parent, "instance".as_ref()).unwrap();
    let source = File::open(temp.path().join("template/rootfs")).unwrap();
    let clone = File::create(temp.path().join("instance/rootfs")).unwrap();
    // SAFETY: FICLONE reads one descriptor argument; both files stay open.
    let cloned = unsafe { libc::ioctl(clone.as_raw_fd(), libc::FICLONE, source.as_raw_fd()) };
    assert_eq!(cloned, 0);
    clone.write_all_at(&[1; 8192], 64 * 1024).unwrap();
    clone.sync_all().unwrap();

    let template = File::open(temp.path().join("template")).unwrap();
    super::super::snapshot(&template, &parent, "snapshot".as_ref(), false).unwrap();
    let snapshotted = std::fs::OpenOptions::new()
        .write(true)
        .open(temp.path().join("snapshot/rootfs"))
        .unwrap();
    snapshotted.write_all_at(&[2; 4096], 0).unwrap();
    snapshotted.sync_all().unwrap();

    let all = base_len as u64;
    assert_eq!(
        measure("template/rootfs"),
        ExtentBytes {
            referenced: all,
            written: all
        }
    );
    assert_eq!(
        measure("instance/rootfs"),
        ExtentBytes {
            referenced: all,
            written: 8192
        }
    );
    assert_eq!(
        measure("snapshot/rootfs"),
        ExtentBytes {
            referenced: all,
            written: 4096
        }
    );
}
