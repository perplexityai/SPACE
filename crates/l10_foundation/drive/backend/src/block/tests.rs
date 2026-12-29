use std::cell::Cell;
use std::fs::{self, File};
use std::io;
use std::os::unix::fs::{FileExt as _, symlink};

use tempfile::TempDir;

use super::*;
use crate::tests::{Endpoint, assert_drive_backend_contract};

/// A regular file stands for the device: its length for the size, its inode
/// for the device number.
const STAND_IN: Kernel = Kernel {
    open: |root, path| open_contained(root, path).map_err(walk_error),
    number: |found| found.is_file().then(|| found.ino()),
    read_only: |_| Ok(false),
    sync: sync_or_fail,
};

const READ_ONLY_STAND_IN: Kernel = Kernel {
    read_only: |_| Ok(true),
    ..STAND_IN
};

thread_local! {
    static FAIL_NEXT_SYNC: Cell<bool> = const { Cell::new(false) };
}

fn sync_or_fail(file: &File) -> io::Result<()> {
    if FAIL_NEXT_SYNC.replace(false) {
        return Err(io::Error::other("lost"));
    }
    file.sync_all()
}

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
    let node = File::options().write(true).open(&path).unwrap();
    for length in [8192, 0] {
        node.set_len(length).unwrap();
        assert!(matches!(drive.check(), Err(DriveError::Unavailable)));
    }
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

#[test]
fn a_read_only_device_grows_by_nothing_and_is_not_synced() {
    let (root, path) = device(4096);
    let kernel = Kernel {
        sync: |_| Err(io::Error::other("synced")),
        ..READ_ONLY_STAND_IN
    };
    let mut drive = drive(&root, &path, kernel);
    let attachment = drive.prepare().unwrap();
    assert!(attachment.read_only());
    assert_eq!(attachment.growth_bytes(), 0);
    drive.flush().unwrap();
}

#[test]
fn a_device_that_does_not_say_whether_it_is_read_only_is_not_pinned() {
    let (root, path) = device(4096);
    // The real question, which a regular file does not answer.
    let kernel = Kernel {
        read_only: device_read_only,
        ..STAND_IN
    };
    let mut drive = drive(&root, &path, kernel);
    assert!(matches!(drive.prepare(), Err(DriveError::Io(_))));
    assert!(matches!(drive.pinned(), Err(DriveError::NotPrepared)));
}

#[test]
fn a_node_with_no_device_behind_it_is_unavailable_and_another_one_replaced() {
    let (root, path) = device(4096);
    let mut drive = drive(&root, &path, STAND_IN);
    drive.prepare().unwrap();
    // As the kernel answers an open of the node of a device that is gone.
    drive.kernel.open = |_, _| {
        Err(DriveError::Io(io::Error::from_raw_os_error(
            nix::libc::ENXIO,
        )))
    };
    assert!(matches!(drive.check(), Err(DriveError::Unavailable)));
    let other = drive.kernel.open;
    drive.kernel.open = |_, _| Err(DriveError::Io(io::Error::from_raw_os_error(nix::libc::EIO)));
    let found = drive.check();
    assert!(
        matches!(&found, Err(DriveError::Io(error)) if error.raw_os_error() == Some(nix::libc::EIO)),
        "{found:?}"
    );
    drive.kernel.open = other;
    fs::rename(&path, root.path().join("old")).unwrap();
    assert!(matches!(drive.check(), Err(DriveError::Missing)));
    File::create(&path).unwrap();
    assert!(matches!(drive.check(), Err(DriveError::Replaced)));
}

/// A regular file at the path, and the first one kept open to read and write
/// it past the backend.
struct StandIn {
    root: TempDir,
    path: PathBuf,
    first: File,
    kernel: Kernel,
}

impl Endpoint for StandIn {
    type Data = Vec<u8>;

    fn open(&self) -> Box<dyn DriveBackend> {
        Box::new(drive(&self.root, &self.path, self.kernel))
    }

    fn data(&self) -> Vec<u8> {
        let mut bytes = vec![0; usize::try_from(self.first.metadata().unwrap().len()).unwrap()];
        self.first.read_exact_at(&mut bytes, 0).unwrap();
        bytes
    }

    fn swap(&self) {
        let other = self.root.path().join("other");
        File::create(&other).unwrap().set_len(4096).unwrap();
        fs::rename(other, &self.path).unwrap();
    }

    fn remove(&self) {
        fs::remove_file(&self.path).unwrap();
    }

    fn fail_next_flush(&self, armed: bool) {
        FAIL_NEXT_SYNC.set(armed);
    }

    fn write(&self, value: u8) {
        self.first.write_all_at(&[value], 0).unwrap();
    }
}

#[test]
fn the_contract_holds_for_a_writable_and_a_read_only_device() {
    for kernel in [STAND_IN, READ_ONLY_STAND_IN] {
        let (root, path) = device(4096);
        let first = File::options().read(true).write(true).open(&path).unwrap();
        assert_drive_backend_contract(&StandIn {
            root,
            path,
            first,
            kernel,
        });
    }
}

/// A node with a file where its folder was cannot be looked at.
#[test]
fn a_node_that_cannot_be_looked_at_is_an_io_error() {
    let root = tempfile::tempdir().unwrap();
    let folder = root.path().join("folder");
    fs::create_dir(&folder).unwrap();
    let path = folder.join("ublkb0");
    File::create(&path).unwrap().set_len(4096).unwrap();
    let mut drive = drive(&root, &path, STAND_IN);
    drive.prepare().unwrap();
    drive.kernel.open = |_, _| {
        Err(DriveError::Io(io::Error::from_raw_os_error(
            nix::libc::ENXIO,
        )))
    };
    fs::remove_dir_all(&folder).unwrap();
    File::create(&folder).unwrap();
    let found = drive.check();
    assert!(
        matches!(&found, Err(DriveError::Io(error)) if error.kind() == io::ErrorKind::NotADirectory),
        "{found:?}"
    );
}

#[test]
fn a_path_through_a_file_is_unsafe() {
    let (root, file) = device(4096);
    let found = drive(&root, &file.join("ublkb0"), STAND_IN).prepare();
    assert!(matches!(found, Err(DriveError::Unsafe)), "{found:?}");
}

/// Run by hand in a guest VM that has the device; it only reads.
#[test]
#[ignore = "needs a block device: SPACE_TEST_BLOCK_DEVICE and SPACE_TEST_BLOCK_DEVICE_BYTES"]
fn a_block_device_of_the_kernel_is_pinned_with_its_size() {
    let path = PathBuf::from(std::env::var_os("SPACE_TEST_BLOCK_DEVICE").unwrap());
    let bytes = std::env::var("SPACE_TEST_BLOCK_DEVICE_BYTES").unwrap();
    let sysfs = Path::new("/sys/class/block").join(path.file_name().unwrap());
    let said = fs::read_to_string(sysfs.join("ro")).unwrap();
    let mut drive = BlockDrive::new("/dev".into(), path);
    let attachment = drive.prepare().unwrap();
    assert_eq!(attachment.read_only(), said.trim() == "1");
    assert_eq!(attachment.size().as_bytes(), bytes.parse::<u64>().unwrap());
    drive.check().unwrap();
    drive.flush().unwrap();
    drive.release().unwrap();
    assert!(matches!(drive.pinned(), Err(DriveError::NotPrepared)));
}
