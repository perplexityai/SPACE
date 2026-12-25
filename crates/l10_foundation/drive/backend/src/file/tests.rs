use std::fs::{self, File, OpenOptions};
use std::io;
use std::os::fd::{AsFd, OwnedFd};
use std::os::unix::fs::{FileExt as _, MetadataExt as _, PermissionsExt as _, symlink};
use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};
use std::sync::mpsc;
use std::time::Duration;

use nix::fcntl::{FcntlArg, FdFlag, fcntl};
use nix::sys::stat::Mode;
use pplx_space_byte_size::DiskSize;
use pplx_space_nofollow_fs::contained_copy::{ContainedCopyError, open_contained};
use tempfile::TempDir;

use super::{
    ATTACHED_ONCE_FILE_NAME, DISCARDED_DIRECTORY_NAME, DISK_FILE_NAME, DriveLock,
    FAIL_NEXT_FILE_SYNC, FileDrive, KEPT_DIRECTORY_NAME, LOCK_FILE_NAME, RETIRED_DIRECTORY_NAME,
    SAVE_COUNTER_FILE_NAME, SYNCED, WALK_OPEN, io_error, is_socket_answer, make_directory,
    open_error, open_or_make_file, walk_error,
};
use crate::tests::model::{check_drive_backend_model, check_drive_backend_model_on_walks};
use crate::tests::{Endpoint, assert_drive_backend_contract};
use crate::{DriveBackend, DriveError};

const DIRECTORY: &str = "drive-a";
const SIZE_BYTES: u64 = 16 * 1024;
const DATA: &[u8] = b"written by the guest";
const DATA_AT: u64 = 4096;

fn size() -> DiskSize {
    DiskSize::b(SIZE_BYTES).unwrap()
}

/// A root for drives and, beside it, a place that is not under the root.
/// Both are in one temporary directory, so one listing shows every change.
struct Host {
    temp: TempDir,
    root: PathBuf,
}

/// One name in a [`Host`] listing. The change time of a directory moves
/// when a name is made in it, even one that is removed again.
#[derive(Debug, PartialEq)]
struct Entry {
    path: PathBuf,
    mode: u32,
    names: u64,
    changed: (i64, i64),
    content: Content,
}

#[derive(Debug, PartialEq)]
enum Content {
    File { bytes: Vec<u8>, blocks: u64 },
    Link(PathBuf),
    Directory,
    Other,
}

impl Host {
    /// A root with nothing in it.
    fn bare() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("root");
        fs::create_dir(&root).unwrap();
        fs::create_dir(temp.path().join("outside")).unwrap();
        Self { temp, root }
    }

    /// A root with no drive, and with what the first lock of the drive
    /// makes. A later lock changes nothing, so a listing before a call and
    /// one after it differ by what the call did.
    fn empty() -> Self {
        let host = Self::bare();
        drop(host.lock());
        host
    }

    /// A root with one drive that `create` made and a guest wrote to.
    fn with_drive() -> Self {
        let host = Self::empty();
        host.create(size()).unwrap();
        let file = OpenOptions::new().write(true).open(host.file()).unwrap();
        file.write_all_at(DATA, DATA_AT).unwrap();
        file.sync_all().unwrap();
        host
    }

    /// A root with what a `create` leaves that stops before it sets the
    /// size.
    fn with_unfinished_drive() -> Self {
        let host = Self::empty();
        fs::create_dir(host.directory()).unwrap();
        File::create(host.file()).unwrap();
        host
    }

    fn directory(&self) -> PathBuf {
        self.root.join(DIRECTORY)
    }

    fn file(&self) -> PathBuf {
        self.directory().join(DISK_FILE_NAME)
    }

    fn counter(&self) -> PathBuf {
        self.directory().join(SAVE_COUNTER_FILE_NAME)
    }

    /// The names in the drive's directory, in order.
    fn names(&self) -> Vec<String> {
        names_in(&self.directory())
    }

    fn outside(&self, name: &str) -> PathBuf {
        self.temp.path().join("outside").join(name)
    }

    fn drive(&self) -> FileDrive {
        FileDrive::new(&self.root, DIRECTORY, false).unwrap()
    }

    fn lock(&self) -> DriveLock {
        self.drive().lock().unwrap()
    }

    /// `create` as a caller runs it: with the drive's lock held.
    fn create(&self, size: DiskSize) -> Result<(), DriveError> {
        let drive = self.drive();
        let mut lock = drive.lock()?;
        drive.create(&mut lock, size)
    }

    /// A raise of the save counter as a caller runs it.
    fn raise(&self) -> Result<u64, DriveError> {
        let drive = self.drive();
        let mut lock = drive.lock()?;
        drive.raise_save_counter(&mut lock)
    }

    /// `retire` as a caller runs it.
    fn retire(&self, others: &[&str]) -> Result<(), DriveError> {
        let drive = self.drive();
        let mut lock = drive.lock()?;
        drive.retire(&mut lock, others)
    }

    /// `discard` as a caller runs it.
    fn discard(&self, others: &[&str]) -> Result<(), DriveError> {
        let drive = self.drive();
        let mut lock = drive.lock()?;
        drive.discard(&mut lock, others)
    }

    /// The drive's kept directory.
    fn kept(&self) -> PathBuf {
        self.root.join(KEPT_DIRECTORY_NAME).join(DIRECTORY)
    }

    fn set_len(&self, length: u64) {
        let file = OpenOptions::new().write(true).open(self.file()).unwrap();
        file.set_len(length).unwrap();
    }

    /// Moves the drive's directory out of the root and leaves a symbolic
    /// link to it.
    fn link_directory(&self) {
        fs::rename(self.directory(), self.outside("moved")).unwrap();
        symlink(self.outside("moved"), self.directory()).unwrap();
    }

    /// Moves the drive's file out of the root and leaves a symbolic link
    /// to it.
    fn link_file(&self) {
        fs::rename(self.file(), self.outside("moved.img")).unwrap();
        symlink(self.outside("moved.img"), self.file()).unwrap();
    }

    /// Makes the root a symbolic link to the real root.
    fn link_root(&mut self) {
        let link = self.temp.path().join("link");
        symlink(&self.root, &link).unwrap();
        self.root = link;
    }

    fn put_directory_at_file(&self) {
        fs::remove_file(self.file()).unwrap();
        fs::create_dir(self.file()).unwrap();
    }

    fn put_fifo_at_file(&self) {
        fs::remove_file(self.file()).unwrap();
        nix::unistd::mkfifo(self.file().as_path(), Mode::S_IRUSR | Mode::S_IWUSR).unwrap();
    }

    /// A socket's name, with nothing that listens: every open of it fails.
    fn put_socket_at_file(&self) {
        fs::remove_file(self.file()).unwrap();
        // The name stays when the listener is gone.
        drop(UnixListener::bind(self.file()).unwrap());
    }

    fn put_file_at_directory(&self) {
        fs::remove_dir_all(self.directory()).unwrap();
        fs::write(self.directory(), b"not a directory").unwrap();
    }

    /// Every name under the temporary directory, with what could change.
    fn listing(&self) -> Vec<Entry> {
        let mut entries = Vec::new();
        let mut pending = vec![self.temp.path().to_path_buf()];
        while let Some(path) = pending.pop() {
            let metadata = fs::symlink_metadata(&path).unwrap();
            let content = if metadata.is_dir() {
                pending.extend(fs::read_dir(&path).unwrap().map(|e| e.unwrap().path()));
                Content::Directory
            } else if metadata.is_symlink() {
                Content::Link(fs::read_link(&path).unwrap())
            } else if metadata.is_file() {
                Content::File {
                    bytes: fs::read(&path).unwrap(),
                    blocks: metadata.blocks(),
                }
            } else {
                Content::Other
            };
            entries.push(Entry {
                path,
                mode: metadata.mode(),
                names: metadata.nlink(),
                changed: (metadata.ctime(), metadata.ctime_nsec()),
                content,
            });
        }
        entries.sort_by(|a, b| a.path.cmp(&b.path));
        entries
    }
}

/// The names in the directory at `path`, in order.
fn names_in(path: &Path) -> Vec<String> {
    let mut names: Vec<_> = fs::read_dir(path)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

/// `prepare` on a drive with one thing wrong: the answer, and that nothing
/// is pinned and nothing on the host changed.
fn assert_prepare_refuses(
    case: &str,
    wrong: impl FnOnce(&mut Host),
    want: impl FnOnce(&DriveError) -> bool,
) {
    let mut host = Host::with_drive();
    wrong(&mut host);
    let before = host.listing();
    let mut drive = host.drive();
    let error = drive.prepare().unwrap_err();
    assert!(want(&error), "{case}: {error:?}");
    assert!(
        matches!(drive.pinned(), Err(DriveError::NotPrepared)),
        "{case}: a refused prepare must pin nothing"
    );
    assert_eq!(host.listing(), before, "{case}: the host changed");
}

/// `create` on a host with one thing wrong: the answer, and that nothing on
/// the host changed. The lock is taken before the thing is made wrong, so
/// that the answer is the one of `create`: with no root, or with a link at
/// it, a lock that is taken after that fails first.
fn assert_create_refuses(
    case: &str,
    host: Host,
    wrong: impl FnOnce(&Host),
    want: impl FnOnce(&DriveError) -> bool,
) {
    let drive = host.drive();
    let mut lock = drive.lock().unwrap();
    wrong(&host);
    let before = host.listing();
    let error = drive.create(&mut lock, size()).unwrap_err();
    assert!(want(&error), "{case}: {error:?}");
    assert_eq!(host.listing(), before, "{case}: the host changed");
}

fn is_unsafe(error: &DriveError) -> bool {
    matches!(error, DriveError::Unsafe)
}

fn is_missing(error: &DriveError) -> bool {
    matches!(error, DriveError::Missing)
}

/// The file that was first at the path, read and written by a descriptor
/// of the test's own.
struct FileEndpoint {
    host: Host,
    first: File,
    read_only: bool,
}

impl FileEndpoint {
    fn new(read_only: bool) -> Self {
        let host = Host::with_drive();
        let first = OpenOptions::new()
            .read(true)
            .write(true)
            .open(host.file())
            .unwrap();
        Self {
            host,
            first,
            read_only,
        }
    }
}

impl Endpoint for FileEndpoint {
    /// Bytes, mode, and the time of the last write.
    type Data = (Vec<u8>, u32, (i64, i64));

    fn open(&self) -> Box<dyn DriveBackend> {
        Box::new(FileDrive::new(&self.host.root, DIRECTORY, self.read_only).unwrap())
    }

    fn data(&self) -> Self::Data {
        let metadata = self.first.metadata().unwrap();
        let mut bytes = vec![0; usize::try_from(metadata.len()).unwrap()];
        self.first.read_exact_at(&mut bytes, 0).unwrap();
        (
            bytes,
            metadata.mode(),
            (metadata.mtime(), metadata.mtime_nsec()),
        )
    }

    fn swap(&self) {
        let other = self.host.outside("other.img");
        File::create(&other).unwrap().set_len(SIZE_BYTES).unwrap();
        fs::rename(other, self.host.file()).unwrap();
    }

    fn remove(&self) {
        fs::remove_file(self.host.file()).unwrap();
    }

    /// The file drive reaches its file through `sync_file`, which fails
    /// once for the thread that set this.
    fn fail_next_flush(&self, armed: bool) {
        FAIL_NEXT_FILE_SYNC.set(armed);
    }

    fn write(&self, value: u8) {
        self.first.write_all_at(&[value], DATA_AT).unwrap();
    }
}

#[test]
fn contract_holds_for_a_plain_file() {
    let endpoint = FileEndpoint::new(false);
    let (bytes, ..) = endpoint.data();
    let at = usize::try_from(DATA_AT).unwrap();
    assert_eq!(u64::try_from(bytes.len()).unwrap(), SIZE_BYTES);
    assert_eq!(&bytes[at..at + DATA.len()], DATA);
    assert_drive_backend_contract(&endpoint);
}

#[test]
fn contract_holds_for_a_read_only_plain_file() {
    let endpoint = FileEndpoint::new(true);
    assert_drive_backend_contract(&endpoint);
}

/// The contract and the model compare the endpoint's data before a call
/// and after it, and change it by `write` where a change must be seen. A
/// `write` that changed more than its one byte would let them pass on a
/// change that no call made.
#[test]
fn the_write_of_the_plain_file_endpoint_changes_one_byte_and_no_other() {
    let endpoint = FileEndpoint::new(false);
    let at = usize::try_from(DATA_AT).unwrap();
    let (before, ..) = endpoint.data();
    let value = !before[at];

    endpoint.write(value);
    let (after, ..) = endpoint.data();
    assert_eq!(after.len(), before.len());
    let changed: Vec<usize> = (0..after.len())
        .filter(|&place| after[place] != before[place])
        .collect();
    assert_eq!(changed, [at], "the places of the bytes that changed");
    assert_eq!(after[at], value);
}

#[test]
fn every_call_sequence_up_to_five_matches_the_model_for_a_plain_file() {
    for read_only in [false, true] {
        assert_eq!(
            check_drive_backend_model(&FileEndpoint::new(read_only)),
            Ok(9331),
            "read_only {read_only}"
        );
    }
}

#[test]
fn long_call_sequences_from_fixed_seeds_match_the_model_for_a_plain_file() {
    for read_only in [false, true] {
        assert_eq!(
            check_drive_backend_model_on_walks(&FileEndpoint::new(read_only)),
            Ok(64),
            "read_only {read_only}"
        );
    }
}

#[test]
fn create_makes_a_private_directory_and_a_sparse_file_of_the_size() {
    let host = Host::empty();
    host.create(size()).unwrap();
    let directory = fs::symlink_metadata(host.directory()).unwrap();
    assert!(directory.is_dir());
    // A new directory inherits the set-group-id bit of its parent, so only
    // the access bits are the drive's to promise.
    assert_eq!(directory.mode() & 0o777, 0o700);
    let file = fs::symlink_metadata(host.file()).unwrap();
    assert!(file.is_file());
    assert_eq!(file.mode() & 0o7777, 0o600);
    assert_eq!(
        (file.len(), file.blocks(), file.nlink()),
        (SIZE_BYTES, 0, 1)
    );
    assert_eq!(
        host.names(),
        [DISK_FILE_NAME, SAVE_COUNTER_FILE_NAME],
        "create must leave no other name in the directory"
    );
}

#[test]
fn prepare_reports_the_file_as_it_is() {
    let host = Host::with_drive();
    let attachment = host.drive().prepare().unwrap();
    assert_eq!(attachment.host_path(), host.file());
    assert_eq!(attachment.size(), size());
    assert!(!attachment.read_only());
    assert_eq!(attachment.growth_bytes(), SIZE_BYTES);

    let mut read_only = FileDrive::new(&host.root, DIRECTORY, true).unwrap();
    let attachment = read_only.prepare().unwrap();
    assert!(attachment.read_only());
    assert_eq!(attachment.growth_bytes(), 0);
    assert_eq!(attachment.size(), size());
}

/// The size is the file's length, not what a `create` was asked for.
#[test]
fn create_keeps_a_file_that_is_there_whatever_its_length() {
    let host = Host::with_drive();
    let before = host.listing();
    host.create(size()).unwrap();
    assert_eq!(
        host.listing(),
        before,
        "create must not change a file that is there"
    );

    let larger = DiskSize::b(SIZE_BYTES * 2).unwrap();
    host.create(larger).unwrap();
    assert_eq!(host.listing(), before, "create must not resize a file");
    assert_eq!(host.drive().prepare().unwrap().size(), size());
}

#[test]
fn create_finishes_a_file_of_length_zero() {
    let host = Host::with_unfinished_drive();
    host.create(size()).unwrap();
    let file = fs::symlink_metadata(host.file()).unwrap();
    assert_eq!((file.len(), file.blocks()), (SIZE_BYTES, 0));
    assert_eq!(host.drive().prepare().unwrap().size(), size());
}

/// A file or a directory as [`SYNCED`] names it.
fn id_of(path: &Path) -> (u64, u64) {
    let metadata = fs::metadata(path).unwrap();
    (metadata.dev(), metadata.ino())
}

/// Runs `call` and gives what it synced, the drive's file and directories,
/// in order.
fn synced_by(call: impl FnOnce()) -> Vec<(u64, u64)> {
    SYNCED.take();
    call();
    SYNCED.take()
}

/// Runs `create` on `host`, under a lock taken before, and gives what it
/// synced, in order.
fn synced_by_create(host: &Host) -> Vec<(u64, u64)> {
    let mut lock = host.lock();
    synced_by(|| host.drive().create(&mut lock, size()).unwrap())
}

/// What a `create` syncs, in its order: the drive's file first, so that a
/// name that is durable leads to a file that has its size, then the
/// drive's directory, then the root.
fn create_order(host: &Host) -> [(u64, u64); 3] {
    [
        id_of(&host.file()),
        id_of(&host.directory()),
        id_of(&host.root),
    ]
}

/// The root holds the name of the drive's directory, so a new drive is
/// durable only when the root is synced too.
#[test]
fn create_syncs_the_file_then_the_directory_then_the_root_when_it_makes_the_directory() {
    let host = Host::empty();
    let synced = synced_by_create(&host);
    assert_eq!(synced, create_order(&host));
}

/// A `create` that made the directory and stopped before its sync of the
/// root leaves that sync to the next one, which finds the directory.
#[test]
fn create_syncs_the_file_then_the_directory_then_the_root_when_it_finds_the_directory() {
    let with_directory = Host::empty();
    fs::create_dir(with_directory.directory()).unwrap();
    let cases = [
        ("an empty directory", with_directory),
        ("a file of length zero", Host::with_unfinished_drive()),
        ("a whole drive", Host::with_drive()),
    ];
    for (case, host) in cases {
        let synced = synced_by_create(&host);
        assert_eq!(synced, create_order(&host), "{case}");
    }
}

/// `create` holds one descriptor of the root. Another directory takes the
/// root's path after the open: the drive is made in the root that was
/// opened, and the directory now at the path gets nothing. No drive is at
/// the drive's path then, which the last look of `create` answers. Before
/// that answer it leaves its empty directory where the lock was taken, in
/// the root that was opened, and syncs the kept directory there.
#[test]
fn create_makes_nothing_in_a_directory_that_took_the_roots_path_and_answers_missing() {
    let host = Host::empty();
    let drive = host.drive();
    let lock = drive.lock().unwrap();
    let opened = drive.open_root().unwrap();
    let moved = host.outside("moved-root");
    fs::rename(&host.root, &moved).unwrap();
    fs::create_dir(&host.root).unwrap();

    let mut answer = None;
    let synced = synced_by(|| answer = Some(drive.create_in(&opened, &lock, size())));
    let error = answer.unwrap().unwrap_err();
    assert!(is_missing(&error), "{error:?}");
    assert_eq!(
        names_in(&host.root),
        [""; 0],
        "create made a name in the directory that took the root's path"
    );
    let directory = moved.join(DIRECTORY);
    assert_eq!(
        names_in(&directory),
        [DISK_FILE_NAME, SAVE_COUNTER_FILE_NAME]
    );
    let file = directory.join(DISK_FILE_NAME);
    assert_eq!(fs::symlink_metadata(&file).unwrap().len(), SIZE_BYTES);
    let kept = moved.join(KEPT_DIRECTORY_NAME).join(DIRECTORY);
    assert_eq!(names_in(&kept), [DISCARDED_DIRECTORY_NAME, LOCK_FILE_NAME]);
    assert_eq!(synced, [id_of(&file), id_of(&directory), id_of(&kept)]);
}

/// The root is opened as the shared walk opens it: a symbolic link at its
/// name is refused, also when the name ends in a `/` or a `.`, after which
/// the OS would follow the link.
#[test]
fn the_root_is_not_opened_through_a_symbolic_link_at_its_name() {
    let mut host = Host::empty();
    host.link_root();
    for end in ["", "/", "/."] {
        let root = PathBuf::from(format!("{}{end}", host.root.display()));
        let drive = FileDrive::new(&root, DIRECTORY, false).unwrap();
        let error = drive.open_root().unwrap_err();
        assert!(is_unsafe(&error), "{end:?}: {error:?}");
    }
}

/// A flush syncs the file that the drive pinned.
#[test]
fn flush_syncs_the_file_it_pinned() {
    let host = Host::with_drive();
    let mut drive = host.drive();
    drive.prepare().unwrap();
    let synced = synced_by(|| drive.flush().unwrap());
    assert_eq!(synced, [id_of(&host.file())]);
}

/// A drive that was named read-only wrote nothing, so its flush has
/// nothing to make durable: it passes and does not reach the file.
#[test]
fn flush_of_a_read_only_drive_syncs_nothing() {
    let host = Host::with_drive();
    let mut drive = FileDrive::new(&host.root, DIRECTORY, true).unwrap();
    drive.prepare().unwrap();
    let synced = synced_by(|| drive.flush().unwrap());
    assert!(synced.is_empty(), "{synced:?}");
}

/// A sync that the OS itself fails, with no help from the file drive: the
/// test puts the end of a pipe in the place of the pinned file, and no
/// pipe can be synced. With the file back, a flush must still fail.
#[test]
fn a_flush_that_the_os_failed_stays_failed_with_the_file_back() {
    let host = Host::with_drive();
    let mut drive = host.drive();
    drive.prepare().unwrap();
    let (_reader, writer) = io::pipe().unwrap();
    let pinned = &mut drive.pin.as_mut().unwrap().file;
    let file = std::mem::replace(pinned, File::from(OwnedFd::from(writer)));
    assert!(
        matches!(drive.flush(), Err(DriveError::Io(_))),
        "the OS must fail the sync of a pipe"
    );
    drive.pin.as_mut().unwrap().file = file;
    assert!(
        drive.flush().is_err(),
        "flush after one that the OS failed must fail"
    );
    drive.release().unwrap();
    drive.prepare().unwrap();
    drive.flush().unwrap();
}

/// How long a test waits for a thread to say that it runs.
const START_BOUND: Duration = Duration::from_secs(30);

/// Waits until each of `count` threads has said that it runs. A test that
/// then gives a call a time in which it must not come back counts that
/// time from threads that run, and not from threads that the host has not
/// started yet: for those, a call that does not wait is not back in time
/// either.
fn wait_for_starts(starts: &mpsc::Receiver<()>, count: usize) {
    for _ in 0..count {
        starts
            .recv_timeout(START_BOUND)
            .expect("a thread did not start in time");
    }
}

/// Two calls that both found a file of length zero must not both give it a
/// size: the later one would cut off what a guest wrote after the first.
#[test]
fn create_waits_for_another_in_the_directory_and_keeps_the_file_it_made() {
    let host = Host::with_unfinished_drive();
    let larger = SIZE_BYTES * 2;
    let (started, starts) = mpsc::channel();
    let (done, wait) = mpsc::channel();
    std::thread::scope(|scope| {
        // What a `create` holds while it works. It is let go when this
        // block ends, also by a failed assertion, so the thread ends.
        let other = host.lock();
        scope.spawn(|| {
            started.send(()).unwrap();
            done.send(host.create(size())).unwrap();
        });
        wait_for_starts(&starts, 1);
        // A `create` that does not wait is here long before this.
        let early = wait.recv_timeout(Duration::from_millis(300));
        assert!(
            matches!(early, Err(mpsc::RecvTimeoutError::Timeout)),
            "create did not wait: {early:?}"
        );
        assert_eq!(fs::symlink_metadata(host.file()).unwrap().len(), 0);

        // The other call gives the file a larger size, and a guest writes
        // beyond the size that the waiting call asks for.
        host.set_len(larger);
        let file = OpenOptions::new().write(true).open(host.file()).unwrap();
        file.write_all_at(DATA, SIZE_BYTES + DATA_AT).unwrap();
        drop(other);
        wait.recv().unwrap().unwrap();
    });
    assert_eq!(fs::symlink_metadata(host.file()).unwrap().len(), larger);
    let mut data = vec![0; DATA.len()];
    File::open(host.file())
        .unwrap()
        .read_exact_at(&mut data, SIZE_BYTES + DATA_AT)
        .unwrap();
    assert_eq!(data, DATA, "the waiting create cut the file");
}

/// Two calls with different sizes that are in `create` at the same time:
/// the one that gets the directory second must leave the file as the first
/// made it.
#[test]
fn creates_with_different_sizes_at_the_same_time_keep_the_file_of_the_first() {
    let host = Host::with_unfinished_drive();
    let (started, starts) = mpsc::channel();
    let (done, wait) = mpsc::channel();
    std::thread::scope(|scope| {
        // Held until both calls are in `create`, so that neither is over
        // before the other starts. It is let go when this block ends, also
        // by a failed assertion, so the threads end.
        let _held = host.lock();
        for bytes in [SIZE_BYTES, SIZE_BYTES * 2] {
            let (host, started, done) = (&host, started.clone(), done.clone());
            scope.spawn(move || {
                started.send(()).unwrap();
                host.create(DiskSize::b(bytes).unwrap()).unwrap();
                // What a caller does next: it takes the size that it finds
                // and writes near the end of it.
                let found = fs::symlink_metadata(host.file()).unwrap().len();
                let file = OpenOptions::new().write(true).open(host.file()).unwrap();
                file.write_all_at(DATA, found - DATA_AT).unwrap();
                done.send(found).unwrap();
            });
        }
        wait_for_starts(&starts, 2);
        // A `create` that does not wait is here long before this.
        let early = wait.recv_timeout(Duration::from_millis(300));
        assert!(
            matches!(early, Err(mpsc::RecvTimeoutError::Timeout)),
            "a create did not wait: {early:?}"
        );
    });
    let found: Vec<u64> = wait.try_iter().collect();
    let length = fs::symlink_metadata(host.file()).unwrap().len();
    assert!(
        [SIZE_BYTES, SIZE_BYTES * 2].contains(&length),
        "the file has the size of neither call: {length}"
    );
    assert_eq!(
        found,
        [length, length],
        "a create gave a new size to a file that another had made"
    );
    let mut data = vec![0; DATA.len()];
    File::open(host.file())
        .unwrap()
        .read_exact_at(&mut data, length - DATA_AT)
        .unwrap();
    assert_eq!(data, DATA, "a create cut the other caller's data");
}

/// `create` as a caller runs it on a drive that it named read-only.
fn create_read_only(host: &Host) -> Result<(), DriveError> {
    let drive = FileDrive::new(&host.root, DIRECTORY, true)?;
    let mut lock = drive.lock()?;
    drive.create(&mut lock, size())
}

/// The kind alone does not tell this refusal from the refusal of another
/// drive's lock, which has the same kind; the words do.
fn is_read_only_refusal(error: &DriveError) -> bool {
    matches!(error, DriveError::Io(error)
        if error.kind() == io::ErrorKind::InvalidInput
            && error.to_string() == "a drive named read-only is not made")
}

/// No directory, no file and no counter, and the same on the next call.
#[test]
fn create_of_a_read_only_drive_is_refused_and_makes_nothing() {
    let host = Host::empty();
    let before = host.listing();
    for call in ["first", "second"] {
        let error = create_read_only(&host).unwrap_err();
        assert!(is_read_only_refusal(&error), "{call}: {error:?}");
        assert_eq!(host.listing(), before, "{call}: the host changed");
    }
}

/// A file of length zero is what a `create` leaves that a crash cut short.
/// The file gets no size and no counter.
#[test]
fn create_of_a_read_only_drive_does_not_finish_a_file_of_length_zero() {
    let host = Host::with_unfinished_drive();
    let before = host.listing();
    let error = create_read_only(&host).unwrap_err();
    assert!(is_read_only_refusal(&error), "{error:?}");
    assert_eq!(host.listing(), before);
}

#[test]
fn creates_at_the_same_time_leave_one_good_file() {
    let host = Host::empty();
    std::thread::scope(|scope| {
        let creates: Vec<_> = (0..8)
            .map(|_| scope.spawn(|| host.create(size())))
            .collect();
        for create in creates {
            create.join().unwrap().unwrap();
        }
    });
    let file = fs::symlink_metadata(host.file()).unwrap();
    assert_eq!((file.len(), file.nlink()), (SIZE_BYTES, 1));
    assert_eq!(host.names(), [DISK_FILE_NAME, SAVE_COUNTER_FILE_NAME]);
    assert_eq!(host.drive().save_counter().unwrap(), 0);
}

/// What a `create` leaves that failed at the last step of the write of the
/// counter: a file of length zero, and a counter whose name is there and is
/// not yet durable.
fn with_a_counter_and_no_size() -> Host {
    let host = Host::with_unfinished_drive();
    fs::write(host.counter(), "0\n").unwrap();
    host
}

/// The counter's name is in the drive's directory, so that directory is
/// the one to sync for it, before the syncs that every `create` makes.
#[test]
fn create_syncs_the_directory_of_a_counter_that_it_finds_with_no_size() {
    let host = with_a_counter_and_no_size();
    let [file, directory, root] = create_order(&host);
    assert_eq!(synced_by_create(&host), [directory, file, directory, root]);
}

/// The sync of a found counter's name comes before the size. With the size
/// first, a crash before the sync keeps the size and can lose the name,
/// and the next `create` gives a file with a size no counter.
#[test]
fn create_gives_no_size_before_the_name_of_a_found_counter_is_synced() {
    let host = with_a_counter_and_no_size();
    let drive = host.drive();
    // The lock first: taking it syncs directories too.
    let mut lock = drive.lock().unwrap();
    super::FAIL_NEXT_DIRECTORY_SYNC.set(true);
    let error = drive.create(&mut lock, size()).unwrap_err();
    assert!(matches!(error, DriveError::Io(_)), "{error:?}");
    assert_eq!(fs::metadata(host.file()).unwrap().len(), 0);

    // What a crash leaves then: the name that was not synced is gone.
    fs::remove_file(host.counter()).unwrap();
    drive.create(&mut lock, size()).unwrap();
    assert_eq!(fs::metadata(host.file()).unwrap().len(), SIZE_BYTES);
    assert_eq!(drive.save_counter().unwrap(), 0);
}

/// Another call can make the directory between the look that finds none
/// and the making. The making then takes the directory that is there.
#[test]
fn a_directory_that_is_there_at_the_making_is_taken_and_not_changed() {
    let host = Host::with_drive();
    let before = host.listing();
    make_directory(&host.directory()).unwrap();
    assert_eq!(host.listing(), before);
}

/// No other failure of the making is taken for a directory that is there.
#[test]
fn a_directory_that_cannot_be_made_is_an_error_and_nothing_is_made() {
    let host = Host::bare();
    let before = host.listing();
    let error = make_directory(&host.root.join("absent").join(DIRECTORY)).unwrap_err();
    assert!(is_missing(&error), "{error:?}");
    assert_eq!(host.listing(), before);
}

/// Whether a program that the process starts does not get `descriptor`.
fn is_closed_on_a_program_start(descriptor: impl AsFd) -> bool {
    let flags = fcntl(descriptor, FcntlArg::F_GETFD).unwrap();
    FdFlag::from_bits_retain(flags).contains(FdFlag::FD_CLOEXEC)
}

/// `create` holds the drive's file while it runs. A program that another
/// thread starts in that time must not get it.
#[test]
fn the_file_that_create_opens_is_closed_on_a_program_start() {
    let host = Host::empty();
    fs::create_dir(host.directory()).unwrap();
    let directory = File::open(host.directory()).unwrap();
    let made = open_or_make_file(&directory).unwrap();
    assert!(is_closed_on_a_program_start(&made));
    let found = open_or_make_file(&directory).unwrap();
    assert!(is_closed_on_a_program_start(&found));
    assert_eq!(host.names(), [DISK_FILE_NAME]);
}

/// The pin is open for as long as the caller keeps the drive prepared. A
/// program that the process starts in that time must not get the file.
#[test]
fn the_pinned_descriptor_is_closed_on_a_program_start() {
    let host = Host::with_drive();
    let mut drive = host.drive();
    drive.prepare().unwrap();
    assert!(is_closed_on_a_program_start(drive.pinned().unwrap()));
}

#[test]
fn create_refuses_a_size_that_is_not_a_multiple_of_512_bytes() {
    for bytes in [1, 511, 513, SIZE_BYTES + 1] {
        let host = Host::empty();
        let before = host.listing();
        let error = host.create(DiskSize::b(bytes).unwrap()).unwrap_err();
        assert!(matches!(error, DriveError::InvalidSize(found) if found == bytes));
        assert_eq!(host.listing(), before, "{bytes}: the host changed");
    }
}

#[test]
fn create_does_not_make_the_root() {
    assert_create_refuses(
        "no root",
        Host::empty(),
        |host| fs::rename(&host.root, host.outside("moved-root")).unwrap(),
        is_missing,
    );
}

/// `create` itself with no root. The lock is taken while the root is
/// there and the root is moved away after it: with no root from the
/// start the lock fails first, and `create` is not reached.
#[test]
fn create_with_its_lock_held_needs_the_root_and_makes_nothing() {
    let host = Host::empty();
    let drive = host.drive();
    let mut lock = drive.lock().unwrap();
    fs::rename(&host.root, host.outside("moved-root")).unwrap();
    let before = host.listing();

    let error = drive.create(&mut lock, size()).unwrap_err();
    assert!(is_missing(&error), "{error:?}");
    assert_eq!(host.listing(), before, "the host changed");
}

/// The checks of `create` look at the root by its path, so a link that is
/// at the path before them is refused by the first of them. Here the link
/// comes after the last check: the host puts the root aside and, at its
/// path, a link to another directory. Only the open of the root is left to
/// refuse it. It does, and nothing is made behind the link.
#[test]
fn create_does_not_open_the_root_through_a_link_that_came_after_its_checks() {
    let host = Host::empty();
    let drive = host.drive();
    let mut lock = drive.lock().unwrap();
    let (aside, other) = (host.outside("root-aside"), host.outside("other-root"));
    fs::create_dir(&other).unwrap();
    super::BEFORE_CREATE_OPENS_ROOT.set(Some(Box::new({
        let (root, aside, other) = (host.root.clone(), aside.clone(), other.clone());
        move || {
            fs::rename(&root, aside).unwrap();
            symlink(other, root).unwrap();
        }
    })));

    let error = drive.create(&mut lock, size()).unwrap_err();
    assert!(is_unsafe(&error), "{error:?}");
    assert!(
        fs::symlink_metadata(&host.root).unwrap().is_symlink(),
        "the root was not swapped for a link while create ran"
    );
    assert_eq!(
        names_in(&other),
        [""; 0],
        "create made a name behind the link"
    );
    assert_eq!(names_in(&aside), [KEPT_DIRECTORY_NAME]);
    assert_eq!(
        names_in(&aside.join(KEPT_DIRECTORY_NAME).join(DIRECTORY)),
        [LOCK_FILE_NAME]
    );
}

/// Sets what the next `create` on this thread meets after its last step
/// in the drive's directory: the host moved that directory out of the
/// root and, with `replace`, made an empty one at its path.
fn move_the_directory_before_create_looks_again(host: &Host, replace: bool) {
    let (directory, moved) = (host.directory(), host.outside("moved"));
    super::BEFORE_CREATE_LOOKS_AGAIN.set(Some(Box::new(move || {
        fs::rename(&directory, moved).unwrap();
        if replace {
            fs::create_dir(directory).unwrap();
        }
    })));
}

/// What `create` made is not at the drive's path, and an `Ok` would say
/// that it is.
#[test]
fn create_fails_when_its_directory_was_moved_away_before_it_answers() {
    let host = Host::empty();
    move_the_directory_before_create_looks_again(&host, false);

    let error = host.create(size()).unwrap_err();
    assert!(is_missing(&error), "{error:?}");
    assert_eq!(
        names_in(&host.outside("moved")),
        [DISK_FILE_NAME, SAVE_COUNTER_FILE_NAME],
        "the move did not come after the last step in the directory"
    );
    assert_eq!(names_in(&host.root), [KEPT_DIRECTORY_NAME]);
}

#[test]
fn create_fails_when_another_directory_is_at_its_path_before_it_answers() {
    let host = Host::empty();
    move_the_directory_before_create_looks_again(&host, true);

    let error = host.create(size()).unwrap_err();
    assert!(matches!(error, DriveError::Replaced), "{error:?}");
    assert_eq!(
        names_in(&host.outside("moved")),
        [DISK_FILE_NAME, SAVE_COUNTER_FILE_NAME],
        "the move did not come after the last step in the directory"
    );
    assert!(host.names().is_empty(), "{:?}", host.names());
}

/// A link must not send the new directory or the new file out of the root.
#[test]
fn create_refuses_a_symbolic_link_on_the_way() {
    assert_create_refuses(
        "root",
        Host::empty(),
        |host| {
            fs::rename(&host.root, host.outside("moved-root")).unwrap();
            symlink(host.outside("moved-root"), &host.root).unwrap();
        },
        is_unsafe,
    );
    assert_create_refuses(
        "directory, to an empty directory",
        Host::empty(),
        |host| {
            fs::create_dir(host.outside("empty")).unwrap();
            symlink(host.outside("empty"), host.directory()).unwrap();
        },
        is_unsafe,
    );
    assert_create_refuses(
        "directory, to nothing",
        Host::empty(),
        |host| symlink(host.outside("absent"), host.directory()).unwrap(),
        is_unsafe,
    );
    assert_create_refuses(
        "file, to a file of length zero",
        Host::with_unfinished_drive(),
        |host| host.link_file(),
        is_unsafe,
    );
    assert_create_refuses(
        "file, to nothing",
        Host::with_unfinished_drive(),
        |host| {
            fs::remove_file(host.file()).unwrap();
            symlink(host.outside("absent.img"), host.file()).unwrap();
        },
        is_unsafe,
    );
}

/// The second name can be outside the root: setting the size would write
/// to a file that is not the drive's.
#[test]
fn create_refuses_a_file_with_a_second_name() {
    assert_create_refuses(
        "second name",
        Host::with_unfinished_drive(),
        |host| fs::hard_link(host.file(), host.outside("second.img")).unwrap(),
        is_unsafe,
    );
}

#[test]
fn create_refuses_what_is_not_a_regular_file_in_a_directory() {
    assert_create_refuses(
        "directory at the file",
        Host::with_unfinished_drive(),
        |host| host.put_directory_at_file(),
        is_unsafe,
    );
    assert_create_refuses(
        "fifo at the file",
        Host::with_unfinished_drive(),
        |host| host.put_fifo_at_file(),
        is_unsafe,
    );
    assert_create_refuses(
        "socket at the file",
        Host::with_unfinished_drive(),
        |host| host.put_socket_at_file(),
        is_unsafe,
    );
    assert_create_refuses(
        "file at the directory",
        Host::with_unfinished_drive(),
        |host| host.put_file_at_directory(),
        is_unsafe,
    );
}

#[test]
fn new_refuses_a_directory_that_is_not_one_name() {
    let host = Host::empty();
    let longest = "n".repeat(255);
    // 127 two-byte letters and one more byte: 255 bytes.
    let longest_in_letters = format!("{}n", "\u{e9}".repeat(127));
    for good in [
        "a",
        "...",
        ".hidden",
        longest.as_str(),
        longest_in_letters.as_str(),
    ] {
        assert!(
            FileDrive::new(&host.root, good, false).is_ok(),
            "{good:?} must be taken"
        );
    }
    let too_long = "n".repeat(256);
    let too_long_in_letters = "\u{e9}".repeat(128);
    for bad in [
        "",
        ".",
        "..",
        "/",
        "a/b",
        "/a",
        "a/",
        "a\0b",
        too_long.as_str(),
        too_long_in_letters.as_str(),
    ] {
        let error = FileDrive::new(&host.root, bad, false).unwrap_err();
        assert!(is_unsafe(&error), "{bad:?}: {error:?}");
    }
    let error = FileDrive::new(Path::new("root"), DIRECTORY, false).unwrap_err();
    assert!(is_unsafe(&error), "a root that is not absolute: {error:?}");
}

#[test]
fn prepare_makes_nothing_where_the_file_or_its_directory_is_absent() {
    assert_prepare_refuses(
        "no file",
        |host| fs::remove_file(host.file()).unwrap(),
        is_missing,
    );
    assert_prepare_refuses(
        "no directory",
        |host| fs::remove_dir_all(host.directory()).unwrap(),
        is_missing,
    );
    assert_prepare_refuses(
        "no root",
        |host| host.root = host.temp.path().join("absent"),
        is_missing,
    );
}

/// Each link leads to the very file `create` made, so only the link is
/// wrong.
#[test]
fn prepare_refuses_a_symbolic_link_on_the_way() {
    assert_prepare_refuses("file", |host| host.link_file(), is_unsafe);
    assert_prepare_refuses("directory", |host| host.link_directory(), is_unsafe);
    assert_prepare_refuses("root", Host::link_root, is_unsafe);
}

#[test]
fn prepare_refuses_a_file_with_a_second_name() {
    assert_prepare_refuses(
        "second name outside the root",
        |host| fs::hard_link(host.file(), host.outside("second.img")).unwrap(),
        is_unsafe,
    );
    assert_prepare_refuses(
        "second name beside the file",
        |host| fs::hard_link(host.file(), host.directory().join("second.img")).unwrap(),
        is_unsafe,
    );
}

/// The fifo has no writer: an open that waits for one would hang here.
#[test]
fn prepare_refuses_what_is_not_a_regular_file_in_a_directory() {
    assert_prepare_refuses(
        "directory at the file",
        |host| host.put_directory_at_file(),
        is_unsafe,
    );
    assert_prepare_refuses(
        "fifo at the file",
        |host| host.put_fifo_at_file(),
        is_unsafe,
    );
    assert_prepare_refuses(
        "socket at the file",
        |host| host.put_socket_at_file(),
        is_unsafe,
    );
    assert_prepare_refuses(
        "file at the directory",
        |host| host.put_file_at_directory(),
        is_unsafe,
    );
}

/// macOS refuses the open of a socket's name with EOPNOTSUPP, where Linux
/// answers ENXIO. No socket on Linux gives the second number, so the tests
/// hand it to the mappings; the sockets of the tests above give the first.
fn the_number_of_macos() -> io::Error {
    io::Error::from_raw_os_error(nix::errno::Errno::EOPNOTSUPP as i32)
}

/// Whether `error` is an I/O error that kept the number of macOS as its
/// source.
fn is_io_with_the_number_of_macos(error: &DriveError) -> bool {
    matches!(error, DriveError::Io(source)
        if source.raw_os_error() == the_number_of_macos().raw_os_error())
}

/// An error of the shared walk, from its call `op`, with the number.
fn of_the_walk(op: &'static str) -> ContainedCopyError {
    ContainedCopyError::Io {
        op,
        path: PathBuf::new(),
        source: the_number_of_macos(),
    }
}

#[test]
fn the_number_that_macos_answers_for_the_open_of_a_socket_is_unsafe() {
    let of_an_open = open_error(the_number_of_macos());
    assert!(is_unsafe(&of_an_open), "{of_an_open:?}");
}

/// The open of the drive's file and the open of a record or a lock file
/// ask `is_socket_answer` for the number that the open gave. No open on
/// Linux gives it the number of macOS, and no test makes one of those
/// opens fail with a number that names no socket, so the two are handed
/// to it here.
#[test]
fn the_number_of_macos_is_a_socket_answer_and_a_refused_permission_is_not() {
    assert!(is_socket_answer(nix::errno::Errno::EOPNOTSUPP));
    assert!(!is_socket_answer(nix::errno::Errno::EACCES));
}

/// On Linux the same number is what a file system answers for a call that
/// it does not have: a sync of a directory, a mkdir.
#[test]
fn the_number_of_macos_stays_an_io_error_of_a_call_that_opens_no_name() {
    let of_a_sync = io_error(the_number_of_macos());
    assert!(is_io_with_the_number_of_macos(&of_a_sync), "{of_a_sync:?}");
}

#[test]
fn the_number_of_macos_is_unsafe_from_an_open_of_the_walk() {
    let of_an_open = walk_error(of_the_walk(WALK_OPEN));
    assert!(is_unsafe(&of_an_open), "{of_an_open:?}");
}

#[test]
fn the_number_of_macos_stays_an_io_error_from_a_look_of_the_walk() {
    let of_a_look = walk_error(of_the_walk("stat"));
    assert!(is_io_with_the_number_of_macos(&of_a_look), "{of_a_look:?}");
}

/// The mapping tells an open of the walk by the name that the walk gives
/// it. With another name there, a socket on macOS would be an I/O error,
/// and no socket on Linux would show it.
#[test]
fn the_walk_names_a_refused_open_as_the_mapping_reads_it() {
    let host = Host::with_drive();
    host.put_socket_at_file();
    let refused = open_contained(&host.root, &host.file()).unwrap_err();
    assert!(
        matches!(&refused, ContainedCopyError::Io { op, .. } if *op == WALK_OPEN),
        "{refused:?}"
    );
}

#[test]
fn prepare_refuses_a_length_that_is_not_a_nonzero_multiple_of_512_bytes() {
    for length in [0, 1, 511, 513, SIZE_BYTES - 1, SIZE_BYTES + 1] {
        assert_prepare_refuses(
            &format!("length {length}"),
            |host| host.set_len(length),
            |error| matches!(error, DriveError::InvalidSize(found) if *found == length),
        );
    }
}

#[test]
fn prepare_takes_the_length_the_file_has() {
    let host = Host::with_drive();
    host.set_len(SIZE_BYTES + 512);
    let attachment = host.drive().prepare().unwrap();
    assert_eq!(attachment.size().as_bytes(), SIZE_BYTES + 512);
    assert_eq!(attachment.growth_bytes(), SIZE_BYTES + 512);
}

/// What the path leads to changes; the pin must not.
fn assert_check_fails(
    case: &str,
    change: impl FnOnce(&Host),
    undo: impl FnOnce(&Host),
    want: impl Fn(&DriveError) -> bool,
) {
    let host = Host::with_drive();
    let mut drive = host.drive();
    let attachment = drive.prepare().unwrap();
    let pinned = pinned_inode(&drive);
    drive.check().unwrap();

    change(&host);
    let error = drive.check().unwrap_err();
    assert!(want(&error), "{case}: {error:?}");
    assert_eq!(pinned_inode(&drive), pinned, "{case}: the pin moved");
    assert_eq!(drive.prepare().unwrap(), attachment, "{case}");
    let error = drive.check().unwrap_err();
    assert!(want(&error), "{case}, checked again: {error:?}");

    undo(&host);
    drive.check().unwrap();
}

fn pinned_inode(drive: &FileDrive) -> u64 {
    let pin = drive.pinned().unwrap().try_clone_to_owned().unwrap();
    File::from(pin).metadata().unwrap().ino()
}

#[test]
fn check_sees_a_file_that_changed_in_size() {
    let unavailable = |error: &DriveError| matches!(error, DriveError::Unavailable);
    for length in [0, SIZE_BYTES - 512, SIZE_BYTES + 512] {
        assert_check_fails(
            &format!("length {length}"),
            |host| host.set_len(length),
            |host| host.set_len(SIZE_BYTES),
            unavailable,
        );
    }
}

#[test]
fn check_sees_a_second_name_of_the_file() {
    assert_check_fails(
        "second name",
        |host| fs::hard_link(host.file(), host.outside("second.img")).unwrap(),
        |host| fs::remove_file(host.outside("second.img")).unwrap(),
        is_unsafe,
    );
}

#[test]
fn check_sees_a_symbolic_link_on_the_way_to_the_same_file() {
    assert_check_fails(
        "file",
        |host| host.link_file(),
        |host| fs::rename(host.outside("moved.img"), host.file()).unwrap(),
        is_unsafe,
    );
    assert_check_fails(
        "directory",
        |host| host.link_directory(),
        |host| {
            fs::remove_file(host.directory()).unwrap();
            fs::rename(host.outside("moved"), host.directory()).unwrap();
        },
        is_unsafe,
    );
}

#[test]
fn check_sees_a_socket_at_the_name_of_the_file() {
    assert_check_fails(
        "socket",
        |host| {
            fs::rename(host.file(), host.outside("moved.img")).unwrap();
            File::create(host.file()).unwrap();
            host.put_socket_at_file();
        },
        |host| fs::rename(host.outside("moved.img"), host.file()).unwrap(),
        is_unsafe,
    );
}

#[test]
fn check_sees_a_directory_that_was_moved_away() {
    assert_check_fails(
        "directory moved",
        |host| fs::rename(host.directory(), host.outside("moved")).unwrap(),
        |host| fs::rename(host.outside("moved"), host.directory()).unwrap(),
        is_missing,
    );
}

/// A suspend flushes the drive it attached, even when the path has since
/// been emptied.
#[test]
fn flush_needs_the_pin_and_not_the_path() {
    let host = Host::with_drive();
    let mut drive = host.drive();
    drive.prepare().unwrap();
    fs::remove_dir_all(host.directory()).unwrap();
    drive.flush().unwrap();
}

#[cfg(target_os = "linux")]
mod linux {
    use std::os::fd::AsRawFd as _;

    use super::*;

    /// How many descriptors of this process are open on the file.
    fn descriptors_on(file: &fs::Metadata) -> usize {
        fs::read_dir("/proc/self/fd")
            .unwrap()
            .filter_map(|entry| fs::metadata(entry.ok()?.path()).ok())
            .filter(|open| (open.dev(), open.ino()) == (file.dev(), file.ino()))
            .count()
    }

    /// A caller binds the pin by its number. What it binds must be the file
    /// that was checked, also after another file took the path.
    #[test]
    fn the_pinned_descriptor_leads_to_the_checked_file_after_a_swap() {
        let endpoint = FileEndpoint::new(false);
        let mut drive = endpoint.host.drive();
        drive.prepare().unwrap();
        endpoint.swap();

        let bound = format!("/proc/self/fd/{}", drive.pinned().unwrap().as_raw_fd());
        let hypervisor = OpenOptions::new().write(true).open(bound).unwrap();
        hypervisor.write_all_at(b"after the swap", 0).unwrap();

        let (first, ..) = endpoint.data();
        assert_eq!(&first[..14], b"after the swap");
        let swapped_in = fs::read(endpoint.host.file()).unwrap();
        assert_eq!(swapped_in, vec![0; first.len()]);
    }

    #[test]
    fn release_drop_and_a_refused_prepare_close_the_descriptor() {
        let host = Host::with_drive();
        let file = fs::metadata(host.file()).unwrap();
        let mut drive = host.drive();
        assert_eq!(descriptors_on(&file), 0);
        drive.prepare().unwrap();
        drive.prepare().unwrap();
        assert_eq!(descriptors_on(&file), 1, "one pin, however often prepared");
        drive.check().unwrap();
        drive.flush().unwrap();
        assert_eq!(
            descriptors_on(&file),
            1,
            "check and flush keep no descriptor"
        );
        drive.release().unwrap();
        assert_eq!(descriptors_on(&file), 0, "after release");

        drive.prepare().unwrap();
        drop(drive);
        assert_eq!(descriptors_on(&file), 0, "after drop");

        host.create(size()).unwrap();
        assert_eq!(descriptors_on(&file), 0, "after create");

        fs::hard_link(host.file(), host.outside("second.img")).unwrap();
        let mut refused = host.drive();
        assert!(is_unsafe(&refused.prepare().unwrap_err()));
        assert_eq!(descriptors_on(&file), 0, "after a refused prepare");
    }
}

mod counter;
mod discard;
mod lock;
mod point;
mod retire;
