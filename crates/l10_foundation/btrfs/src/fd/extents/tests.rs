use super::accounting::*;
use super::*;

/// An item whose logical range is `num_bytes`. For an on-disk extent, the
/// whole (possibly compressed) extent's ram and disk sizes differ, and only
/// `num_bytes` is what this item references.
fn item(generation: u64, kind: u8, disk_bytenr: u64, num_bytes: u64) -> Vec<u8> {
    let inline = kind == FILE_EXTENT_INLINE;
    let mut item = Vec::new();
    item.extend(generation.to_le_bytes());
    let ram_bytes = if inline { num_bytes } else { num_bytes * 4 };
    item.extend(ram_bytes.to_le_bytes());
    item.extend([0, 0, 0, 0, kind]); // compression, encryption, other_encoding, type
    if !inline {
        item.extend(disk_bytenr.to_le_bytes());
        item.extend((num_bytes / 2 + 1).to_le_bytes()); // disk_num_bytes
        item.extend(num_bytes.to_le_bytes()); // offset into the extent
        item.extend(num_bytes.to_le_bytes());
    }
    item
}

#[test]
fn accounting_counts_referenced_ranges_written_since_the_cutoff() {
    let mut accounting = Accounting::new(10);
    for extent in [
        item(9, FILE_EXTENT_REG, 4096, 100), // written before the cutoff
        item(10, FILE_EXTENT_REG, 8192, 20), // written in the cutoff transaction
        item(11, FILE_EXTENT_PREALLOC, 9000, 3), // allocated since
        item(12, FILE_EXTENT_REG, 0, 1_000), // hole
        item(12, FILE_EXTENT_INLINE, 0, 7),
    ] {
        accounting.add(&extent).unwrap();
    }
    assert_eq!(accounting.written, 30);
    assert!(
        accounting
            .add(&item(12, FILE_EXTENT_REG, 1, 1)[..40])
            .is_err()
    );
    assert!(accounting.add(&item(12, 3, 1, 1)).is_err());
}

/// The design rests on kernel behavior: a reflink copies the source's extent
/// generation and a snapshot shares its items, so data keeps the generation it
/// was written in wherever it is cloned. Measured from an owner's creation,
/// shared template data is excluded and the owner's own writes stay counted
/// after they move to a new inode and their source is deleted.
#[test]
fn written_bytes_follow_data_through_reflinks_and_snapshots() {
    use std::os::fd::AsRawFd;
    use std::os::unix::fs::FileExt;

    let Some(root) = std::env::var_os("SPACE_NOCOW_TEST_BTRFS_DIR") else {
        assert!(
            std::env::var_os("CI").is_none()
                && std::env::var_os("SPACE_CI_REQUIRE_TEST_DEPS").is_none(),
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
            for name in ["owner/restored", "owner/instance", "template"] {
                if let Err(error) = crate::force_delete_subvolume_if_present(&self.0.join(name)) {
                    eprintln!("btrfs test cleanup failed: {error}");
                }
            }
        }
    }
    let _cleanup = Cleanup(temp.path());
    let path = |name: &str| temp.path().join(name);
    let commit = || {
        let directory = File::open(temp.path()).unwrap();
        // SAFETY: syncfs only reads the live descriptor.
        assert_eq!(unsafe { libc::syncfs(directory.as_raw_fd()) }, 0);
    };
    let reflink = |source: &str, target: &str| {
        let source = File::open(path(source)).unwrap();
        let target = File::create(path(target)).unwrap();
        // SAFETY: FICLONE reads one descriptor argument; both files stay open.
        let cloned = unsafe { libc::ioctl(target.as_raw_fd(), libc::FICLONE, source.as_raw_fd()) };
        assert_eq!(cloned, 0);
        target
    };
    let deadline = || Instant::now() + std::time::Duration::from_secs(10);
    let written = |name: &str, since: u64| {
        written_bytes(&File::open(path(name)).unwrap(), since, deadline()).unwrap()
    };
    // One base extent, split by the instance's writes into more items than one
    // search chunk returns.
    let base_len: u64 = 8 * 1024 * 1024;
    let overwrites: u64 = 800;

    let parent = File::open(temp.path()).unwrap();
    super::super::create_subvolume(&parent, "template".as_ref()).unwrap();
    let template_generation = inode_generation(&File::open(path("template")).unwrap()).unwrap();
    std::fs::write(path("template/rootfs"), vec![0x5a; base_len as usize]).unwrap();
    commit();

    std::fs::create_dir(path("owner")).unwrap();
    let since = inode_generation(&File::open(path("owner")).unwrap()).unwrap();
    let owner = File::open(path("owner")).unwrap();
    super::super::create_subvolume(&owner, "instance".as_ref()).unwrap();
    let instance = reflink("template/rootfs", "owner/instance/rootfs");
    for block in 0..overwrites {
        instance.write_all_at(&[1; 4096], block * 8192).unwrap();
    }
    instance.sync_all().unwrap();
    assert_eq!(written("owner/instance/rootfs", since), overwrites * 4096);

    // Export to a new inode in a later transaction, then drop the source.
    commit();
    std::fs::create_dir(path("owner/checkpoint")).unwrap();
    reflink("owner/instance/rootfs", "owner/checkpoint/rootfs");
    crate::force_delete_subvolume_if_present(&path("owner/instance")).unwrap();
    assert_eq!(written("owner/checkpoint/rootfs", since), overwrites * 4096);

    let template = File::open(path("template")).unwrap();
    super::super::snapshot(&template, &owner, "restored".as_ref(), false).unwrap();
    let restored = std::fs::OpenOptions::new()
        .write(true)
        .open(path("owner/restored/rootfs"))
        .unwrap();
    restored.write_all_at(&[2; 4096], 0).unwrap();
    restored.sync_all().unwrap();
    assert_eq!(written("owner/restored/rootfs", since), 4096);

    assert_eq!(written("template/rootfs", template_generation), base_len);
}
