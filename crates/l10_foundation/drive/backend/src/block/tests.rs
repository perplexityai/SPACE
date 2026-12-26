use std::fs::{self, File};
use std::io;
use std::os::unix::fs::symlink;

use tempfile::TempDir;

use super::*;

/// A regular file stands for the device: its length for the size, its inode
/// for the device number.
const STAND_IN: Kernel = Kernel {
    number: |found| found.is_file().then(|| found.ino()),
    sync: File::sync_all,
};

fn device(bytes: u64) -> (TempDir, PathBuf) {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("ublkb0");
    File::create(&path).unwrap().set_len(bytes).unwrap();
    (root, path)
}

fn drive(root: &TempDir, path: &std::path::Path, kernel: Kernel) -> BlockDrive {
    BlockDrive::over(root.path().to_owned(), path.to_owned(), kernel)
}

#[test]
fn only_a_block_device_reached_with_no_link_is_pinned() {
    let (root, file) = device(4096);
    let link = root.path().join("link");
    symlink(&file, &link).unwrap();
    for path in [file.clone(), link.clone(), root.path().to_owned()] {
        let mut real = BlockDrive::new(root.path().to_owned(), path);
        assert!(matches!(
            real.prepare(),
            Err(DriveError::Unsafe | DriveError::Io(_))
        ));
        assert!(matches!(real.pinned(), Err(DriveError::NotPrepared)));
    }
    assert!(matches!(
        BlockDrive::new(root.path().to_owned(), file).prepare(),
        Err(DriveError::Unsafe)
    ));
    // Also a link to what would pass.
    drive(&root, &link, STAND_IN).prepare().unwrap_err();
}

#[test]
fn a_pinned_device_gives_its_size_until_it_is_released() {
    let (root, path) = device(8192);
    let mut drive = drive(&root, &path, STAND_IN);
    let attachment = drive.prepare().unwrap();
    assert_eq!(attachment.size().as_bytes(), 8192);
    assert_eq!(attachment.growth_bytes(), 8192);
    assert!(!attachment.read_only());
    drive.check().unwrap();
    drive.flush().unwrap();
    // A repeat answers from the pin, whatever the path holds now.
    fs::remove_file(&path).unwrap();
    assert_eq!(drive.prepare().unwrap(), attachment);
    drive.release().unwrap();
    drive.release().unwrap();
    assert!(matches!(drive.pinned(), Err(DriveError::NotPrepared)));
    assert!(matches!(drive.check(), Err(DriveError::NotPrepared)));
    assert!(matches!(drive.flush(), Err(DriveError::NotPrepared)));
    assert!(matches!(drive.prepare(), Err(DriveError::Missing)));
}

#[test]
fn a_size_that_no_drive_can_have_is_refused() {
    for bytes in [0, 100] {
        let (root, path) = device(bytes);
        let found = drive(&root, &path, STAND_IN).prepare();
        assert!(matches!(found, Err(DriveError::InvalidSize(size)) if size == bytes));
    }
}

#[test]
fn check_tells_a_device_that_is_stopped_gone_or_another() {
    let (root, path) = device(4096);
    let mut drive = drive(&root, &path, STAND_IN);
    drive.prepare().unwrap();
    File::options()
        .write(true)
        .open(&path)
        .unwrap()
        .set_len(0)
        .unwrap();
    assert!(matches!(drive.check(), Err(DriveError::Unavailable)));
    fs::rename(&path, root.path().join("old")).unwrap();
    assert!(matches!(drive.check(), Err(DriveError::Missing)));
    File::create(&path).unwrap().set_len(4096).unwrap();
    assert!(matches!(drive.check(), Err(DriveError::Replaced)));
}

#[test]
fn a_flush_that_failed_stays_failed() {
    let (root, path) = device(4096);
    let broken = Kernel {
        sync: |_| Err(io::Error::other("lost")),
        ..STAND_IN
    };
    let mut drive = drive(&root, &path, broken);
    drive.prepare().unwrap();
    assert!(matches!(drive.flush(), Err(DriveError::Io(_))));
    drive.kernel.sync = File::sync_all;
    assert!(matches!(drive.flush(), Err(DriveError::FlushFailed)));
}

/// Run by hand in a guest VM that has the device; it only reads.
#[test]
#[ignore = "needs a block device: SPACE_TEST_BLOCK_DEVICE and SPACE_TEST_BLOCK_DEVICE_BYTES"]
fn a_block_device_of_the_kernel_is_pinned_with_its_size() {
    let path = PathBuf::from(std::env::var_os("SPACE_TEST_BLOCK_DEVICE").unwrap());
    let bytes = std::env::var("SPACE_TEST_BLOCK_DEVICE_BYTES").unwrap();
    let mut drive = BlockDrive::new("/dev".into(), path);
    let attachment = drive.prepare().unwrap();
    assert_eq!(attachment.size().as_bytes(), bytes.parse::<u64>().unwrap());
    drive.check().unwrap();
    drive.flush().unwrap();
    drive.release().unwrap();
    assert!(matches!(drive.pinned(), Err(DriveError::NotPrepared)));
}
