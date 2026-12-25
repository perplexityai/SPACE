use std::ffi::OsStr;
use std::io;
#[cfg(target_os = "linux")]
use std::process::Command;

use nix::errno::Errno;

use super::discard::is_not_empty;
use super::retire::write_record;
use super::*;
use crate::file::counter::SAVE_COUNTER_TEMPORARY_NAME;
#[cfg(target_os = "linux")]
use crate::file::point::flags_for_the_clone;
use crate::file::point::{CLONE_IN_A_TEST, CloneInATest, FAIL_NEXT_IDENTITY};
use crate::file::{FAIL_NEXT_DIRECTORY_SYNC, POINT_NAME_MAX_BYTES, POINT_TEMPORARY_NAME, Point};

/// The name of the point that most tests take.
const POINT: &str = "save-1";

/// An identity that no take gave.
const PLANTED: &str = "00000000000000000000000000000000";

/// What a guest writes to the file after a point was taken.
const LATER: &[u8] = b"written after the point";

/// Stands in for the clone where the file system of the test cannot
/// clone: fills the empty file with the bytes of the other. The steps
/// around the clone are then the ones that the drive runs.
fn copy_in_the_place_of_a_clone(mut source: &File, mut clone: &File) -> io::Result<()> {
    io::copy(&mut source, &mut clone).map(drop)
}

/// What a file system that cannot clone answers, and no file is filled.
fn refuse_the_clone(_source: &File, _clone: &File) -> io::Result<()> {
    Err(io::Error::from_raw_os_error(Errno::EOPNOTSUPP as i32))
}

/// From here on the calls of this test fill a clone with a copy.
fn clone_by_copy() {
    let stand_in: CloneInATest = copy_in_the_place_of_a_clone;
    CLONE_IN_A_TEST.set(Some(stand_in));
}

/// From here on the calls of this test are refused the clone.
fn refuse_clones() {
    let stand_in: CloneInATest = refuse_the_clone;
    CLONE_IN_A_TEST.set(Some(stand_in));
}

/// From here on the calls of this test clone as the drive does.
fn clone_as_the_drive_does() {
    CLONE_IN_A_TEST.set(None);
}

fn is_the_refusal(error: &DriveError) -> bool {
    let number = Some(Errno::EOPNOTSUPP as i32);
    matches!(error, DriveError::Io(error) if error.raw_os_error() == number)
}

fn is_other_lock(error: &DriveError) -> bool {
    matches!(error, DriveError::Io(error) if error.kind() == io::ErrorKind::InvalidInput)
}

fn is_there_already(error: &DriveError) -> bool {
    matches!(error, DriveError::Io(error) if error.kind() == io::ErrorKind::AlreadyExists)
}

fn is_io(error: &DriveError) -> bool {
    matches!(error, DriveError::Io(_))
}

/// The identity in the file name of the point `name`, and [`PLANTED`] when
/// no file name in the drive's directory is that of the point. It takes no
/// lock, so that a test that holds the drive's lock can ask.
fn identity_of(host: &Host, name: &str) -> String {
    let prefix = format!("point-{name}~");
    let of_the_name = |entry: fs::DirEntry| {
        let file_name = entry.file_name().into_string().ok()?;
        let identity = file_name.strip_prefix(&prefix)?.strip_suffix(".img")?;
        Some(identity.to_owned())
    };
    fs::read_dir(host.directory())
        .ok()
        .and_then(|entries| entries.flatten().find_map(of_the_name))
        .unwrap_or_else(|| PLANTED.to_owned())
}

/// The path of the file of the point `name`: of the one that is there, or
/// of one with the identity [`PLANTED`].
fn point_file(host: &Host, name: &str) -> PathBuf {
    let identity = identity_of(host, name);
    host.directory()
        .join(format!("point-{name}~{identity}.img"))
}

/// The names in the drive's directory, in order, with no identity in the
/// file name of a point.
fn names(host: &Host) -> Vec<String> {
    let without_identity = |name: String| match name.split_once('~') {
        Some((start, end)) if end.ends_with(".img") => format!("{start}.img"),
        _ => name,
    };
    let mut names: Vec<_> = host.names().into_iter().map(without_identity).collect();
    names.sort();
    names
}

fn temporary(host: &Host) -> PathBuf {
    host.directory().join(POINT_TEMPORARY_NAME)
}

/// The names in the directory of a drive that has the points `taken` and
/// nothing of the caller's, in order.
fn names_with(taken: &[&str]) -> Vec<String> {
    let mut names = Vec::from([DISK_FILE_NAME, SAVE_COUNTER_FILE_NAME].map(String::from));
    for name in taken {
        names.push(format!("point-{name}.img"));
    }
    names.sort();
    names
}

fn counter_of(host: &Host) -> u64 {
    host.drive().save_counter().unwrap()
}

/// A take as a caller runs it: with the drive's lock held.
fn take(host: &Host, name: &str) -> Result<u64, DriveError> {
    let drive = host.drive();
    let mut lock = drive.lock()?;
    let (saved, _) = drive.take_point(&mut lock, name)?;
    Ok(saved)
}

/// A put back as a caller runs it.
fn put_back(host: &Host, name: &str) -> Result<u64, DriveError> {
    let mut drive = host.drive();
    let mut lock = drive.lock()?;
    drive.put_point_back(&mut lock, name, &identity_of(host, name))
}

/// A drop of the point that is under `name` now.
fn drop_point(host: &Host, name: &str) -> Result<(), DriveError> {
    drop_point_of(host, name, &identity_of(host, name))
}

/// A drop as a caller runs it, of the identity that it holds.
fn drop_point_of(host: &Host, name: &str, identity: &str) -> Result<(), DriveError> {
    let drive = host.drive();
    let mut lock = drive.lock()?;
    drive.drop_point(&mut lock, name, identity)
}

/// The list of the points as a caller reads it.
fn points(host: &Host) -> Result<Vec<String>, DriveError> {
    let drive = host.drive();
    let mut lock = drive.lock()?;
    Ok(names_of(drive.points(&mut lock)?))
}

fn names_of(points: Vec<Point>) -> Vec<String> {
    points.into_iter().map(|point| point.name).collect()
}

/// A drive that a guest wrote to, with the point [`POINT`] of it. The
/// take raised the counter from zero to one.
fn with_point() -> Host {
    let host = Host::with_drive();
    clone_by_copy();
    take(&host, POINT).unwrap();
    host
}

/// Writes to the drive's file as a guest does after a point was taken.
fn write_later(host: &Host) {
    let file = OpenOptions::new().write(true).open(host.file()).unwrap();
    file.write_all_at(LATER, DATA_AT).unwrap();
    file.sync_all().unwrap();
}

/// Names that no point has. One with a `/` would lead out of the drive's
/// directory.
const NOT_NAMES: [&str; 12] = [
    "",
    ".",
    "..",
    "/",
    "a/b",
    "../drive-b",
    "a b",
    "a\0b",
    "a\nb",
    "a:b",
    "a*",
    "\u{e9}",
];

#[test]
fn every_call_on_a_point_refuses_a_name_that_no_point_has_and_changes_nothing() {
    let host = with_point();
    let before = host.listing();
    for name in NOT_NAMES {
        let answer = take(&host, name);
        assert!(
            matches!(answer, Err(DriveError::Unsafe)),
            "take {name:?}: {answer:?}"
        );
        let answer = put_back(&host, name);
        assert!(
            matches!(answer, Err(DriveError::Unsafe)),
            "put back {name:?}: {answer:?}"
        );
        let answer = drop_point(&host, name);
        assert!(
            matches!(answer, Err(DriveError::Unsafe)),
            "drop {name:?}: {answer:?}"
        );
    }
    assert_eq!(host.listing(), before, "the host changed");
}

/// The file name of a point is `point-<name>~<identity>.img`, and a file
/// name holds 255 bytes.
#[test]
fn a_name_of_212_bytes_is_the_name_of_a_point_and_one_of_213_bytes_is_refused() {
    let host = Host::with_drive();
    clone_by_copy();
    let longest = "a".repeat(212);
    let answer = take(&host, &longest);
    assert!(matches!(answer, Ok(0)), "212 bytes: {answer:?}");
    assert_eq!(points(&host).unwrap(), [longest.as_str()]);
    assert_eq!(names(&host), names_with(&[longest.as_str()]));

    let before = host.listing();
    let too_long = "a".repeat(213);
    let answer = take(&host, &too_long);
    assert!(
        matches!(answer, Err(DriveError::PointNameTooLong(213))),
        "take, 213 bytes: {answer:?}"
    );
    let answer = put_back(&host, &too_long);
    assert!(
        matches!(answer, Err(DriveError::PointNameTooLong(213))),
        "put back, 213 bytes: {answer:?}"
    );
    let answer = drop_point(&host, &too_long);
    assert!(
        matches!(answer, Err(DriveError::PointNameTooLong(213))),
        "drop, 213 bytes: {answer:?}"
    );
    assert_eq!(host.listing(), before, "the host changed");
    assert_eq!(names(&host), names_with(&[longest.as_str()]));
    assert_eq!(POINT_NAME_MAX_BYTES, 212);
}

/// A lock that is not the drive's own serializes nothing for it.
#[test]
fn every_call_on_a_point_refuses_the_lock_of_another_drive_and_changes_nothing() {
    let host = with_point();
    let beside = FileDrive::new(&host.root, "drive-b", false).unwrap();
    let mut beside = beside.lock().unwrap();
    fs::create_dir(host.outside("root")).unwrap();
    let elsewhere = FileDrive::new(&host.outside("root"), DIRECTORY, false).unwrap();
    let mut elsewhere = elsewhere.lock().unwrap();
    let before = host.listing();
    let locks = [
        ("another directory", &mut beside),
        ("another root", &mut elsewhere),
    ];
    for (case, lock) in locks {
        let answer = host.drive().take_point(lock, "save-2");
        assert!(
            matches!(&answer, Err(error) if is_other_lock(error)),
            "{case}, take: {answer:?}"
        );
        let answer = host
            .drive()
            .put_point_back(lock, POINT, &identity_of(&host, POINT));
        assert!(
            matches!(&answer, Err(error) if is_other_lock(error)),
            "{case}, put back: {answer:?}"
        );
        let answer = host
            .drive()
            .drop_point(lock, POINT, &identity_of(&host, POINT));
        assert!(
            matches!(&answer, Err(error) if is_other_lock(error)),
            "{case}, drop: {answer:?}"
        );
        let answer = host.drive().points(lock);
        assert!(
            matches!(&answer, Err(error) if is_other_lock(error)),
            "{case}, list: {answer:?}"
        );
    }
    assert_eq!(host.listing(), before, "the host changed");
}

/// The lock holds the drive of the root it was taken in, and not the
/// drive that has the same name in the root at that path now.
#[test]
fn every_call_on_a_point_refuses_the_lock_of_a_root_put_aside_and_changes_nothing() {
    let host = with_point();
    let mut stale = host.lock();
    fs::rename(&host.root, host.outside("aside")).unwrap();
    fs::create_dir(&host.root).unwrap();
    host.create(size()).unwrap();
    take(&host, POINT).unwrap();
    let before = host.listing();

    let answer = host.drive().take_point(&mut stale, "save-2");
    assert!(
        matches!(&answer, Err(error) if is_other_lock(error)),
        "take: {answer:?}"
    );
    let answer = host
        .drive()
        .put_point_back(&mut stale, POINT, &identity_of(&host, POINT));
    assert!(
        matches!(&answer, Err(error) if is_other_lock(error)),
        "put back: {answer:?}"
    );
    let answer = host
        .drive()
        .drop_point(&mut stale, POINT, &identity_of(&host, POINT));
    assert!(
        matches!(&answer, Err(error) if is_other_lock(error)),
        "drop: {answer:?}"
    );
    let answer = host.drive().points(&mut stale);
    assert!(
        matches!(&answer, Err(error) if is_other_lock(error)),
        "list: {answer:?}"
    );
    assert_eq!(host.listing(), before, "the host changed");
}

/// No drive is there: one that was never made, and one that is retired.
/// So no point is there, which is what a drop is for.
#[test]
fn a_drive_that_is_not_there_has_no_point_to_take_put_back_or_list_and_a_drop_passes() {
    let retired = Host::with_drive();
    retired.retire(&[]).unwrap();
    for (case, host) in [("never made", Host::empty()), ("retired", retired)] {
        clone_by_copy();
        let before = host.listing();
        let answer = take(&host, POINT);
        assert!(
            matches!(answer, Err(DriveError::Missing)),
            "{case}, take: {answer:?}"
        );
        let answer = put_back(&host, POINT);
        assert!(
            matches!(answer, Err(DriveError::Missing)),
            "{case}, put back: {answer:?}"
        );
        let answer = points(&host);
        assert!(
            matches!(answer, Err(DriveError::Missing)),
            "{case}, list: {answer:?}"
        );
        let answer = drop_point(&host, POINT);
        assert!(matches!(answer, Ok(())), "{case}, drop: {answer:?}");
        assert_eq!(host.listing(), before, "{case}: the host changed");
    }
}

/// What `retire` leaves when it stops after the record: the drive is
/// retired, and its directory and its points are still there. Only the
/// record tells the calls that no drive is there.
#[test]
fn a_drive_that_retire_left_whole_has_no_point_to_take_put_back_or_list_and_a_drop_passes() {
    let host = with_point();
    write_record(&host);
    let before = host.listing();
    let answer = take(&host, "save-2");
    assert!(
        matches!(answer, Err(DriveError::Missing)),
        "take: {answer:?}"
    );
    let answer = put_back(&host, POINT);
    assert!(
        matches!(answer, Err(DriveError::Missing)),
        "put back: {answer:?}"
    );
    let answer = points(&host);
    assert!(
        matches!(answer, Err(DriveError::Missing)),
        "list: {answer:?}"
    );
    let answer = drop_point(&host, POINT);
    assert!(matches!(answer, Ok(())), "drop: {answer:?}");
    assert_eq!(host.listing(), before, "the host changed");
}

/// With no root the answer is `Missing`, as that of every call is.
#[test]
fn a_drop_with_no_root_is_missing() {
    let host = with_point();
    let mut lock = host.lock();
    fs::rename(&host.root, host.outside("aside")).unwrap();
    let answer = host
        .drive()
        .drop_point(&mut lock, POINT, &identity_of(&host, POINT));
    assert!(matches!(answer, Err(DriveError::Missing)), "{answer:?}");
}

#[test]
fn take_point_returns_the_number_from_before_its_raise() {
    let host = Host::with_drive();
    assert_eq!(host.raise().unwrap(), 1);
    clone_by_copy();
    let answer = take(&host, POINT);
    assert!(matches!(answer, Ok(1)), "{answer:?}");
    let answer = take(&host, "save-2");
    assert!(matches!(answer, Ok(2)), "{answer:?}");
}

#[test]
fn take_point_raises_the_counter_by_one() {
    let host = Host::with_drive();
    assert_eq!(host.raise().unwrap(), 1);
    clone_by_copy();
    take(&host, POINT).unwrap();
    assert_eq!(counter_of(&host), 2);
    take(&host, "save-2").unwrap();
    assert_eq!(counter_of(&host), 3);
}

#[test]
fn take_point_makes_a_private_file_with_the_bytes_of_the_drives_file_and_keeps_that_file() {
    let host = Host::with_drive();
    clone_by_copy();
    let file = id_of(&host.file());
    let bytes = fs::read(host.file()).unwrap();
    take(&host, POINT).unwrap();

    assert_eq!(fs::read(point_file(&host, POINT)).unwrap(), bytes);
    let point = fs::symlink_metadata(point_file(&host, POINT)).unwrap();
    assert!(point.is_file());
    assert_eq!((point.mode() & 0o7777, point.nlink()), (0o600, 1));
    assert_eq!(names(&host), names_with(&[POINT]));
    assert_eq!(id_of(&host.file()), file, "the drive's file is another");
    assert_eq!(fs::read(host.file()).unwrap(), bytes);
}

/// The point that is there can hold what the file held at another time.
/// Nothing can tell, so it is not replaced and not taken for the new one.
#[test]
fn take_point_refuses_a_name_that_has_a_point_and_keeps_that_point() {
    let host = with_point();
    write_later(&host);
    symlink(host.outside("elsewhere"), point_file(&host, "link")).unwrap();
    fs::create_dir(point_file(&host, "directory")).unwrap();
    let before = host.listing();
    for name in [POINT, "link", "directory"] {
        let answer = take(&host, name);
        assert!(
            matches!(&answer, Err(error) if is_there_already(error)),
            "{name}: {answer:?}"
        );
    }
    assert_eq!(host.listing(), before, "the host changed");
}

/// A take that stopped after it made the clone left it at the temporary
/// name. It is not a point, and the next take does not fail on it.
#[test]
fn take_point_removes_a_temporary_file_that_an_earlier_call_left() {
    let host = Host::with_drive();
    clone_by_copy();
    fs::write(temporary(&host), b"half a clone").unwrap();
    let bytes = fs::read(host.file()).unwrap();
    let answer = take(&host, POINT);
    assert!(matches!(answer, Ok(0)), "{answer:?}");
    assert_eq!(names(&host), names_with(&[POINT]));
    assert_eq!(fs::read(point_file(&host, POINT)).unwrap(), bytes);
}

/// No bytes are copied in the place of a clone: the take fails with what
/// the file system answered.
#[test]
fn take_point_fails_as_the_file_system_does_when_it_cannot_clone() {
    let host = Host::with_drive();
    refuse_clones();
    let answer = take(&host, POINT);
    assert!(
        matches!(&answer, Err(error) if is_the_refusal(error)),
        "{answer:?}"
    );
    assert!(!point_file(&host, POINT).exists(), "a point was made");
}

#[test]
fn a_take_that_cannot_clone_leaves_no_file_behind() {
    let host = Host::with_drive();
    refuse_clones();
    let bytes = fs::read(host.file()).unwrap();
    let answer = take(&host, POINT);
    assert!(
        matches!(&answer, Err(error) if is_the_refusal(error)),
        "{answer:?}"
    );
    assert_eq!(names(&host), names_with(&[]));
    assert_eq!(fs::read(host.file()).unwrap(), bytes);
}

/// The clone gets its name after its sync: a name that is there leads to
/// a clone that is whole on the disk.
#[test]
fn a_take_whose_clone_is_not_synced_gives_the_point_no_name() {
    let host = Host::with_drive();
    clone_by_copy();
    let mut lock = host.lock();
    FAIL_NEXT_FILE_SYNC.set(true);
    let answer = host.drive().take_point(&mut lock, POINT);
    let was_reached = !FAIL_NEXT_FILE_SYNC.take();
    assert!(matches!(&answer, Err(error) if is_io(error)), "{answer:?}");
    assert!(was_reached, "the take synced no file");
    assert_eq!(names(&host), names_with(&[]));
}

/// The file first, so that the name leads to a whole clone, then the
/// directory, which holds the name.
#[test]
fn take_point_syncs_the_clone_then_the_directory() {
    let host = Host::with_drive();
    clone_by_copy();
    let mut lock = host.lock();
    let drive = host.drive();
    let synced = synced_by(|| {
        drive.take_point(&mut lock, POINT).unwrap();
    });
    let order = [id_of(&point_file(&host, POINT)), id_of(&host.directory())];
    assert_eq!(synced, order);
}

/// The raise is the last step: the point is durable before it. A take
/// that fails before the raise leaves the number that the file has. The
/// name has a point then, so the caller drops it and takes it again.
#[test]
fn take_point_raises_nothing_when_the_sync_of_the_directory_fails() {
    let host = Host::with_drive();
    clone_by_copy();
    let mut lock = host.lock();
    FAIL_NEXT_DIRECTORY_SYNC.set(true);
    let answer = host.drive().take_point(&mut lock, POINT);
    let was_reached = !FAIL_NEXT_DIRECTORY_SYNC.take();
    assert!(matches!(&answer, Err(error) if is_io(error)), "{answer:?}");
    assert!(was_reached, "the take synced no directory");
    assert_eq!(counter_of(&host), 0, "the counter was raised");
    assert_eq!(names(&host), names_with(&[POINT]));

    let answer = host.drive().take_point(&mut lock, POINT);
    assert!(
        matches!(&answer, Err(error) if is_there_already(error)),
        "the repeat: {answer:?}"
    );
    host.drive()
        .drop_point(&mut lock, POINT, &identity_of(&host, POINT))
        .unwrap();
    let answer = host.drive().take_point(&mut lock, POINT);
    assert!(matches!(answer, Ok((0, _))), "after the drop: {answer:?}");
    assert_eq!(counter_of(&host), 1);
}

/// A take that is refused, or that fails before the point is durable,
/// leaves the counter as it was.
#[test]
fn a_take_that_is_refused_raises_nothing() {
    let host = with_point();
    assert_eq!(counter_of(&host), 1);

    take(&host, "a/b").unwrap_err();
    assert_eq!(counter_of(&host), 1, "a name that no point has");

    let beside = FileDrive::new(&host.root, "drive-b", false).unwrap();
    let mut beside = beside.lock().unwrap();
    host.drive().take_point(&mut beside, "save-2").unwrap_err();
    assert_eq!(counter_of(&host), 1, "the lock of another drive");

    take(&host, POINT).unwrap_err();
    assert_eq!(counter_of(&host), 1, "a name that has a point");

    refuse_clones();
    take(&host, "save-2").unwrap_err();
    assert_eq!(counter_of(&host), 1, "a clone that was refused");

    clone_by_copy();
    let mut lock = host.lock();
    FAIL_NEXT_FILE_SYNC.set(true);
    host.drive().take_point(&mut lock, "save-2").unwrap_err();
    assert_eq!(counter_of(&host), 1, "a clone that was not synced");
    assert_eq!(names(&host), names_with(&[POINT]));
}

/// A take on a drive with one thing wrong about its file: the answer, and
/// that nothing on the host changed.
fn assert_take_refuses_the_file(
    case: &str,
    wrong: impl FnOnce(&Host),
    want: impl Fn(&DriveError) -> bool,
) {
    let host = Host::with_drive();
    clone_by_copy();
    wrong(&host);
    let before = host.listing();
    let answer = take(&host, POINT);
    assert!(
        matches!(&answer, Err(error) if want(error)),
        "{case}: {answer:?}"
    );
    assert_eq!(host.listing(), before, "{case}: the host changed");
}

#[test]
fn take_point_refuses_a_file_that_is_not_one_regular_file_with_one_name() {
    assert_take_refuses_the_file("a symbolic link", Host::link_file, is_unsafe);
    assert_take_refuses_the_file(
        "a second name",
        |host| fs::hard_link(host.file(), host.outside("second.img")).unwrap(),
        is_unsafe,
    );
    assert_take_refuses_the_file("a directory", Host::put_directory_at_file, is_unsafe);
    assert_take_refuses_the_file(
        "no file",
        |host| fs::remove_file(host.file()).unwrap(),
        is_missing,
    );
}

#[test]
fn take_point_fails_and_makes_nothing_when_the_counter_is_at_its_last_number() {
    let host = Host::with_drive();
    clone_by_copy();
    fs::write(host.counter(), format!("{}\n", u64::MAX)).unwrap();
    let before = host.listing();
    let answer = take(&host, POINT);
    assert!(matches!(&answer, Err(error) if is_io(error)), "{answer:?}");
    assert_eq!(host.listing(), before, "the host changed");
}

/// What the file system of the test refuses a clone with: asked of the OS
/// with two files of the test's own, beside the root. `Some` holds the
/// number of the error, and `None` says that the file system clones.
#[cfg(target_os = "linux")]
fn refusal_of_the_file_system(host: &Host) -> Option<i32> {
    fs::write(host.outside("to-clone"), DATA).unwrap();
    let source = File::open(host.outside("to-clone")).unwrap();
    let clone = File::create(host.outside("clone")).unwrap();
    match rustix::fs::ioctl_ficlone(&clone, &source) {
        Ok(()) => None,
        Err(errno) => Some(errno.raw_os_error()),
    }
}

/// The take with nothing in the place of the clone, on the file system
/// that the test runs on, whatever it is. The test first asks the OS for
/// a clone of a file of its own. Where that passes, the take must make a
/// whole point. Where it fails, the take must fail with the same error
/// and leave nothing: a copy of the bytes in the place of the clone would
/// pass here.
#[cfg(target_os = "linux")]
#[test]
fn take_point_clones_where_the_file_system_does_and_fails_as_it_does_where_not() {
    let host = Host::with_drive();
    let refusal = refusal_of_the_file_system(&host);
    clone_as_the_drive_does();
    let bytes = fs::read(host.file()).unwrap();
    let answer = take(&host, POINT);
    match refusal {
        None => {
            assert!(matches!(answer, Ok(0)), "it clones: {answer:?}");
            assert_eq!(fs::read(point_file(&host, POINT)).unwrap(), bytes);
            assert_eq!(names(&host), names_with(&[POINT]));
            assert_eq!(counter_of(&host), 1);
        }
        Some(number) => {
            assert!(
                matches!(&answer, Err(DriveError::Io(e)) if e.raw_os_error() == Some(number)),
                "it does not clone, and answers {number}: {answer:?}"
            );
            assert_eq!(names(&host), names_with(&[]));
            assert_eq!(counter_of(&host), 0);
        }
    }
    assert_eq!(fs::read(host.file()).unwrap(), bytes);
}

/// No clone is known for another OS: the take fails and copies nothing.
#[cfg(not(target_os = "linux"))]
#[test]
fn take_point_fails_and_leaves_nothing_where_no_clone_is_known_for_the_os() {
    let host = Host::with_drive();
    clone_as_the_drive_does();
    let answer = take(&host, POINT);
    assert!(
        matches!(&answer, Err(DriveError::Io(e)) if e.kind() == io::ErrorKind::Unsupported),
        "{answer:?}"
    );
    assert_eq!(names(&host), names_with(&[]));
    assert_eq!(counter_of(&host), 0);
}

#[test]
fn put_point_back_makes_the_file_a_new_file_with_the_bytes_of_the_point() {
    let host = with_point();
    let taken = fs::read(host.file()).unwrap();
    write_later(&host);
    assert_ne!(fs::read(host.file()).unwrap(), taken);
    let old = id_of(&host.file());

    put_back(&host, POINT).unwrap();
    assert_eq!(fs::read(host.file()).unwrap(), taken);
    assert_ne!(id_of(&host.file()), old, "the file is the old one");
    let file = fs::symlink_metadata(host.file()).unwrap();
    assert!(file.is_file());
    assert_eq!((file.mode() & 0o7777, file.nlink()), (0o600, 1));
    assert_eq!(names(&host), names_with(&[POINT]));
}

/// The point is not used up: it holds what it held, and goes back again.
#[test]
fn put_point_back_keeps_the_point_and_each_one_raises_the_counter_by_one() {
    let host = with_point();
    let taken = fs::read(host.file()).unwrap();
    let point = id_of(&point_file(&host, POINT));
    assert_eq!(counter_of(&host), 1);

    write_later(&host);
    let answer = put_back(&host, POINT);
    assert!(matches!(answer, Ok(2)), "the first: {answer:?}");
    assert_eq!(counter_of(&host), 2);

    write_later(&host);
    let answer = put_back(&host, POINT);
    assert!(matches!(answer, Ok(3)), "the second: {answer:?}");
    assert_eq!(counter_of(&host), 3);

    assert_eq!(fs::read(host.file()).unwrap(), taken);
    assert_eq!(id_of(&point_file(&host, POINT)), point);
    assert_eq!(fs::read(point_file(&host, POINT)).unwrap(), taken);
}

/// The raise is the first step. A put back that stops after it leaves the
/// old file under a number that no save holds.
#[test]
fn put_point_back_raises_the_counter_before_it_touches_the_file() {
    let host = with_point();
    write_later(&host);
    let old = id_of(&host.file());
    let bytes = fs::read(host.file()).unwrap();
    refuse_clones();

    let answer = put_back(&host, POINT);
    assert!(
        matches!(&answer, Err(error) if is_the_refusal(error)),
        "{answer:?}"
    );
    assert_eq!(counter_of(&host), 2, "the counter was not raised first");
    assert_eq!(id_of(&host.file()), old, "the file is another");
    assert_eq!(fs::read(host.file()).unwrap(), bytes);
    assert_eq!(names(&host), names_with(&[POINT]));
}

/// The clone takes the file's name after its sync, as a point does.
#[test]
fn a_put_back_whose_clone_is_not_synced_keeps_the_old_file() {
    let host = with_point();
    write_later(&host);
    let old = id_of(&host.file());
    let mut lock = host.lock();
    FAIL_NEXT_FILE_SYNC.set(true);
    let answer = host
        .drive()
        .put_point_back(&mut lock, POINT, &identity_of(&host, POINT));
    let was_reached = !FAIL_NEXT_FILE_SYNC.take();
    assert!(matches!(&answer, Err(error) if is_io(error)), "{answer:?}");
    assert!(was_reached, "the put back synced no file");
    assert_eq!(id_of(&host.file()), old, "the file is another");
    assert_eq!(names(&host), names_with(&[POINT]));
}

#[test]
fn put_point_back_syncs_the_clone_then_the_directory() {
    let host = with_point();
    let mut lock = host.lock();
    let mut drive = host.drive();
    let synced = synced_by(|| {
        drive
            .put_point_back(&mut lock, POINT, &identity_of(&host, POINT))
            .unwrap();
    });
    let order = [id_of(&host.file()), id_of(&host.directory())];
    assert_eq!(synced, order);
}

/// The file that `prepare` pinned is not the drive's file after a put
/// back. The handle keeps no descriptor of it.
#[test]
fn put_point_back_lets_go_of_the_pin_and_the_next_prepare_pins_the_new_file() {
    let host = with_point();
    let mut drive = host.drive();
    let attachment = drive.prepare().unwrap();
    let old = pinned_inode(&drive);
    let mut lock = host.lock();

    drive
        .put_point_back(&mut lock, POINT, &identity_of(&host, POINT))
        .unwrap();
    assert!(
        matches!(drive.pinned(), Err(DriveError::NotPrepared)),
        "the handle kept the descriptor from before the put back"
    );
    assert!(matches!(drive.check(), Err(DriveError::NotPrepared)));

    assert_eq!(drive.prepare().unwrap(), attachment);
    let new = pinned_inode(&drive);
    assert_ne!(new, old);
    assert_eq!(new, fs::metadata(host.file()).unwrap().ino());
    drive.check().unwrap();
}

/// A put back that stops part of the way leaves no pin either. Here the
/// clone fails, after the raise.
#[test]
fn a_put_back_whose_clone_fails_after_the_raise_leaves_no_pin() {
    let host = with_point();
    let mut drive = host.drive();
    drive.prepare().unwrap();
    let mut lock = host.lock();
    refuse_clones();

    let answer = drive.put_point_back(&mut lock, POINT, &identity_of(&host, POINT));
    assert!(
        matches!(&answer, Err(error) if is_the_refusal(error)),
        "{answer:?}"
    );
    assert_eq!(counter_of(&host), 2, "the raise did not come first");
    assert!(
        matches!(drive.pinned(), Err(DriveError::NotPrepared)),
        "the handle kept the descriptor from before the put back"
    );
}

/// Here the last sync fails, after the rename: the file is the new one and
/// the counter is raised. The old file has no name, so a descriptor of it
/// is of no use.
#[test]
fn a_put_back_whose_directory_is_not_synced_leaves_no_pin() {
    let host = with_point();
    let taken = fs::read(host.file()).unwrap();
    write_later(&host);
    let mut drive = host.drive();
    drive.prepare().unwrap();
    let old = id_of(&host.file());
    let mut lock = host.lock();

    FAIL_NEXT_DIRECTORY_SYNC.set(true);
    let answer = drive.put_point_back(&mut lock, POINT, &identity_of(&host, POINT));
    let was_reached = !FAIL_NEXT_DIRECTORY_SYNC.take();
    assert!(matches!(&answer, Err(error) if is_io(error)), "{answer:?}");
    assert!(was_reached, "the put back synced no directory");
    assert_ne!(id_of(&host.file()), old, "the file is the old one");
    assert_eq!(fs::read(host.file()).unwrap(), taken);
    assert_eq!(counter_of(&host), 2);
    assert_eq!(names(&host), names_with(&[POINT]));
    assert!(
        matches!(drive.pinned(), Err(DriveError::NotPrepared)),
        "the handle kept the descriptor from before the put back"
    );
}

#[test]
fn another_handle_that_pinned_the_old_file_is_told_that_it_was_replaced() {
    let host = with_point();
    let mut other = host.drive();
    other.prepare().unwrap();
    other.check().unwrap();
    put_back(&host, POINT).unwrap();
    let answer = other.check();
    assert!(matches!(answer, Err(DriveError::Replaced)), "{answer:?}");
}

/// A name with no point is refused before the first step: the counter and
/// the pin are as they were.
#[test]
fn put_point_back_of_a_name_with_no_point_is_missing_and_changes_nothing() {
    let host = with_point();
    let mut drive = host.drive();
    drive.prepare().unwrap();
    let pinned = pinned_inode(&drive);
    let mut lock = host.lock();
    let before = host.listing();

    let answer = drive.put_point_back(&mut lock, "save-2", PLANTED);
    assert!(matches!(answer, Err(DriveError::Missing)), "{answer:?}");
    assert_eq!(host.listing(), before, "the host changed");
    assert_eq!(pinned_inode(&drive), pinned, "the pin moved");
    assert_eq!(counter_of(&host), 1);
}

/// A put back of a point with one thing wrong about its file: it is
/// refused as not safe, and nothing on the host changed.
fn assert_put_back_refuses(case: &str, wrong: impl FnOnce(&Host)) {
    let host = with_point();
    wrong(&host);
    let before = host.listing();
    let answer = put_back(&host, POINT);
    assert!(
        matches!(answer, Err(DriveError::Unsafe)),
        "{case}: {answer:?}"
    );
    assert_eq!(host.listing(), before, "{case}: the host changed");
}

#[test]
fn put_point_back_refuses_a_point_that_is_not_one_regular_file_with_one_name() {
    assert_put_back_refuses("a symbolic link", |host| {
        fs::rename(point_file(host, POINT), host.outside("moved.img")).unwrap();
        symlink(host.outside("moved.img"), point_file(host, POINT)).unwrap();
    });
    assert_put_back_refuses("a second name", |host| {
        fs::hard_link(point_file(host, POINT), host.outside("second.img")).unwrap();
    });
    assert_put_back_refuses("a directory", |host| {
        fs::remove_file(point_file(host, POINT)).unwrap();
        fs::create_dir(point_file(host, POINT)).unwrap();
    });
}

/// A put back on a drive with one thing wrong, after `prepare`: the answer,
/// and that nothing on the host changed and the handle kept its pin.
fn assert_put_back_refused_with_the_pin_kept(
    case: &str,
    wrong: impl FnOnce(&Host),
    want: impl Fn(&DriveError) -> bool,
) {
    let host = with_point();
    let mut drive = host.drive();
    drive.prepare().unwrap();
    let pinned = pinned_inode(&drive);
    let mut lock = host.lock();
    wrong(&host);
    let before = host.listing();
    let answer = drive.put_point_back(&mut lock, POINT, &identity_of(&host, POINT));
    assert!(
        matches!(&answer, Err(error) if want(error)),
        "{case}: {answer:?}"
    );
    assert_eq!(host.listing(), before, "{case}: the host changed");
    assert_eq!(pinned_inode(&drive), pinned, "{case}: the pin moved");
}

#[test]
fn put_point_back_refuses_a_drives_file_that_is_absent_a_link_or_has_two_names() {
    assert_put_back_refused_with_the_pin_kept(
        "no file",
        |host| fs::remove_file(host.file()).unwrap(),
        is_missing,
    );
    assert_put_back_refused_with_the_pin_kept("a symbolic link", Host::link_file, is_unsafe);
    assert_put_back_refused_with_the_pin_kept(
        "a second name",
        |host| fs::hard_link(host.file(), host.outside("second.img")).unwrap(),
        is_unsafe,
    );
}

#[test]
fn put_point_back_fails_and_changes_nothing_when_the_counter_is_at_its_last_number() {
    assert_put_back_refused_with_the_pin_kept(
        "the last number",
        |host| fs::write(host.counter(), format!("{}\n", u64::MAX)).unwrap(),
        is_io,
    );
}

/// The pipe has no writer: an open that waits for one would not come back.
/// The calls run on a thread of their own, so that the test fails then and
/// does not hang.
#[test]
fn take_point_and_put_point_back_do_not_wait_on_a_pipe_at_the_drives_file() {
    let host = with_point();
    host.put_fifo_at_file();
    let before = host.listing();
    let (answered, answers) = mpsc::channel();
    let root = host.root.clone();
    let identity = identity_of(&host, POINT);
    std::thread::spawn(move || {
        let mut drive = FileDrive::new(&root, DIRECTORY, false).unwrap();
        let mut lock = drive.lock().unwrap();
        let taken = drive.take_point(&mut lock, "save-2");
        let put = drive.put_point_back(&mut lock, POINT, &identity);
        // The test is gone when it did not wait this long.
        let _ = answered.send((taken, put));
    });
    let (taken, put) = answers
        .recv_timeout(START_BOUND)
        .expect("a call did not come back from the pipe");
    assert!(matches!(taken, Err(DriveError::Unsafe)), "take: {taken:?}");
    assert!(matches!(put, Err(DriveError::Unsafe)), "put back: {put:?}");
    assert_eq!(host.listing(), before, "the host changed");
}

#[test]
fn put_point_back_removes_a_temporary_file_that_an_earlier_call_left() {
    let host = with_point();
    let taken = fs::read(host.file()).unwrap();
    write_later(&host);
    fs::write(temporary(&host), b"half a clone").unwrap();
    let answer = put_back(&host, POINT);
    assert!(matches!(answer, Ok(2)), "{answer:?}");
    assert_eq!(names(&host), names_with(&[POINT]));
    assert_eq!(fs::read(host.file()).unwrap(), taken);
}

/// A drive that the caller named read-only gets no new file.
#[test]
fn put_point_back_is_refused_for_a_drive_named_read_only_and_changes_nothing() {
    let host = with_point();
    write_later(&host);
    let mut lock = host.lock();
    let before = host.listing();
    let mut drive = FileDrive::new(&host.root, DIRECTORY, true).unwrap();
    let answer = drive.put_point_back(&mut lock, POINT, &identity_of(&host, POINT));
    assert!(
        matches!(&answer, Err(error) if is_read_only_refusal(error)),
        "{answer:?}"
    );
    assert_eq!(host.listing(), before, "the host changed");
}

#[test]
fn drop_point_removes_the_point_and_syncs_the_directory() {
    let host = with_point();
    let bytes = fs::read(host.file()).unwrap();
    let mut lock = host.lock();
    let drive = host.drive();
    let synced = synced_by(|| {
        drive
            .drop_point(&mut lock, POINT, &identity_of(&host, POINT))
            .unwrap();
    });
    assert_eq!(synced, [id_of(&host.directory())]);
    assert_eq!(names(&host), names_with(&[]));
    assert_eq!(fs::read(host.file()).unwrap(), bytes);
    assert_eq!(counter_of(&host), 1);
}

/// A drop that removed the point and stopped before its sync is finished
/// by the next one, which finds no point.
#[test]
fn drop_point_of_a_name_with_no_point_passes_and_syncs_the_directory() {
    let host = Host::with_drive();
    let mut lock = host.lock();
    let drive = host.drive();
    let mut answer = Ok(());
    let synced =
        synced_by(|| answer = drive.drop_point(&mut lock, POINT, &identity_of(&host, POINT)));
    assert!(matches!(answer, Ok(())), "{answer:?}");
    assert_eq!(synced, [id_of(&host.directory())]);
    assert_eq!(names(&host), names_with(&[]));
}

#[test]
fn drop_point_leaves_the_other_points() {
    let host = with_point();
    take(&host, "save-2").unwrap();
    let other = fs::read(point_file(&host, "save-2")).unwrap();
    drop_point(&host, POINT).unwrap();
    assert_eq!(names(&host), names_with(&["save-2"]));
    assert_eq!(fs::read(point_file(&host, "save-2")).unwrap(), other);
    assert_eq!(points(&host).unwrap(), ["save-2"]);
}

#[test]
fn drop_point_takes_a_symbolic_link_and_not_what_it_leads_to() {
    let host = Host::with_drive();
    fs::write(host.outside("kept.img"), b"not the drive's").unwrap();
    symlink(host.outside("kept.img"), point_file(&host, POINT)).unwrap();
    drop_point(&host, POINT).unwrap();
    assert_eq!(names(&host), names_with(&[]));
    let kept = fs::read(host.outside("kept.img")).unwrap();
    assert_eq!(kept, b"not the drive's");
}

/// Only what has the file name of a point is on the list: not the drive's
/// own names, not what the caller keeps, and not a file name that holds
/// what is not the name of a point.
#[test]
fn points_lists_the_names_of_the_points_in_order_and_no_other_name() {
    let host = Host::with_drive();
    clone_by_copy();
    assert!(points(&host).unwrap().is_empty());
    for name in ["b", "a", "a.b_c-1", "B"] {
        take(&host, name).unwrap();
    }
    let others = [
        POINT_TEMPORARY_NAME,
        SAVE_COUNTER_TEMPORARY_NAME,
        ATTACHED_ONCE_FILE_NAME,
        "record",
        "point-.img",
        "point-a b.img",
        "point-a.img.old",
        "a-point-a.img",
        "point-c",
    ];
    for other in others {
        fs::write(host.directory().join(other), b"not a point").unwrap();
    }
    assert_eq!(points(&host).unwrap(), ["B", "a", "a.b_c-1", "b"]);
}

/// A point holds bytes of the drive, and `retire` is not given its name.
#[test]
fn retire_refuses_a_drive_that_has_a_point_until_the_point_is_dropped() {
    let host = with_point();
    let before = host.listing();
    let answer = host.retire(&[]);
    assert!(
        matches!(&answer, Err(error) if is_not_empty(error)),
        "{answer:?}"
    );
    assert_eq!(host.listing(), before, "the host changed");

    drop_point(&host, POINT).unwrap();
    host.retire(&[]).unwrap();
    assert!(!host.directory().exists());
}

#[test]
fn discard_refuses_a_drive_that_has_a_point() {
    let host = with_point();
    let answer = host.discard(&[]);
    assert!(
        matches!(&answer, Err(error) if is_not_empty(error)),
        "{answer:?}"
    );
    assert_eq!(names(&host), names_with(&[POINT]));
}

/// The temporary name is the drive's: what a take or a put back left at
/// it goes with the drive.
#[test]
fn retire_takes_away_a_temporary_file_of_a_point() {
    let host = Host::with_drive();
    fs::write(temporary(&host), b"half a clone").unwrap();
    let answer = host.retire(&[]);
    assert!(matches!(answer, Ok(())), "{answer:?}");
    assert!(!host.directory().exists());
}

#[test]
fn discard_takes_away_a_temporary_file_of_a_point() {
    let host = Host::with_drive();
    fs::write(temporary(&host), b"half a clone").unwrap();
    let answer = host.discard(&[]);
    assert!(matches!(answer, Ok(())), "{answer:?}");
    assert!(!host.directory().exists());
    assert_eq!(names_in(&host.kept()), [LOCK_FILE_NAME]);
}

/// What the list shows: each point's name and identity, and an empty
/// identity for a file that is listed with none.
fn listed(host: &Host) -> Vec<(String, String)> {
    let drive = host.drive();
    let mut lock = drive.lock().unwrap();
    let points = drive.points(&mut lock).unwrap().into_iter();
    points
        .map(|point| (point.name, point.identity.unwrap_or_default()))
        .collect()
}

/// A take that the test expects to pass: the new point's identity.
fn take_identity(host: &Host, name: &str) -> String {
    let drive = host.drive();
    let mut lock = drive.lock().unwrap();
    drive.take_point(&mut lock, name).unwrap().1
}

#[test]
fn each_take_gives_its_point_an_identity_that_the_list_answers() {
    let host = Host::with_drive();
    clone_by_copy();
    let first = take_identity(&host, POINT);
    let second = take_identity(&host, "save-2");
    for identity in [&first, &second] {
        assert_eq!(identity.len(), 32, "{identity}");
        assert!(identity.bytes().all(|byte| byte.is_ascii_hexdigit()));
    }
    assert_ne!(first, second);
    assert_eq!(
        listed(&host),
        [
            (POINT.to_owned(), first.clone()),
            ("save-2".to_owned(), second)
        ]
    );
    drop_point_of(&host, POINT, &first).unwrap();
    assert_ne!(take_identity(&host, POINT), first);
}

/// A drop unlinked the point, its sync failed, and another caller then
/// took a point under the same name. The repeat of the drop, and a put
/// back by the first caller, are refused: the new point is not theirs.
#[test]
fn a_repeated_drop_does_not_take_the_point_that_another_take_made_under_the_name() {
    let host = Host::with_drive();
    clone_by_copy();
    let first = take_identity(&host, POINT);
    let mut lock = host.lock();
    FAIL_NEXT_DIRECTORY_SYNC.set(true);
    let answer = host.drive().drop_point(&mut lock, POINT, &first);
    let was_reached = !FAIL_NEXT_DIRECTORY_SYNC.take();
    assert!(matches!(&answer, Err(error) if is_io(error)), "{answer:?}");
    assert!(was_reached, "the drop synced no directory");
    drop(lock);

    write_later(&host);
    let second = take_identity(&host, POINT);
    let before = host.listing();
    let answer = drop_point_of(&host, POINT, &first);
    assert!(
        matches!(answer, Err(DriveError::OtherPoint)),
        "drop: {answer:?}"
    );
    let mut drive = host.drive();
    drive.prepare().unwrap();
    let mut lock = host.lock();
    let answer = drive.put_point_back(&mut lock, POINT, &first);
    assert!(
        matches!(answer, Err(DriveError::OtherPoint)),
        "put back: {answer:?}"
    );
    assert!(drive.pinned().is_ok(), "the pin is gone");
    drop(lock);
    assert_eq!(host.listing(), before, "the host changed");

    drop_point_of(&host, POINT, &second).unwrap();
    // No point is under the name now, so the first caller's drop passes.
    drop_point_of(&host, POINT, &first).unwrap();
    assert_eq!(names(&host), names_with(&[]));
}

/// `OtherPoint` says that the caller's point is gone. After a drop whose
/// sync failed, the answer is durable only if the directory is synced.
#[test]
fn a_drop_that_answers_other_point_after_a_failed_sync_syncs_the_directory() {
    let host = Host::with_drive();
    clone_by_copy();
    let first = take_identity(&host, POINT);
    let mut lock = host.lock();
    FAIL_NEXT_DIRECTORY_SYNC.set(true);
    host.drive()
        .drop_point(&mut lock, POINT, &first)
        .unwrap_err();
    FAIL_NEXT_DIRECTORY_SYNC.set(true);
    host.drive().take_point(&mut lock, POINT).unwrap_err();
    FAIL_NEXT_DIRECTORY_SYNC.set(false);
    let drive = host.drive();
    let mut answer = Ok(());
    let synced = synced_by(|| answer = drive.drop_point(&mut lock, POINT, &first));
    assert!(
        matches!(answer, Err(DriveError::OtherPoint)),
        "drop: {answer:?}"
    );
    assert_eq!(synced, [id_of(&host.directory())]);
}

/// A sync that fails is the answer in the place of `OtherPoint`.
#[test]
fn a_drop_of_another_identity_whose_sync_fails_answers_that_failure() {
    let host = with_point();
    let before = host.listing();
    let mut lock = host.lock();
    FAIL_NEXT_DIRECTORY_SYNC.set(true);
    let answer = host.drive().drop_point(&mut lock, POINT, PLANTED);
    let was_reached = !FAIL_NEXT_DIRECTORY_SYNC.take();
    assert!(matches!(&answer, Err(error) if is_io(error)), "{answer:?}");
    assert!(was_reached, "the drop synced no directory");
    assert_eq!(host.listing(), before, "the host changed");
}

/// The name and the identity are refused from their own bytes: with the
/// lock of another drive, which every call that reaches the drive refuses,
/// the answer is that of the name.
#[test]
fn a_name_that_no_point_has_is_refused_before_the_lock_is_looked_at() {
    let host = with_point();
    let beside = FileDrive::new(&host.root, "drive-b", false).unwrap();
    let mut lock = beside.lock().unwrap();
    let before = host.listing();
    let too_long = "a".repeat(213);
    for (name, length) in [(too_long.as_str(), Some(213)), ("a/b", None)] {
        let is_the_names = |error: &DriveError| match length {
            Some(length) => matches!(error, DriveError::PointNameTooLong(n) if *n == length),
            None => matches!(error, DriveError::Unsafe),
        };
        let answer = host.drive().take_point(&mut lock, name);
        assert!(
            matches!(&answer, Err(error) if is_the_names(error)),
            "take {name:?}: {answer:?}"
        );
        let answer = host.drive().put_point_back(&mut lock, name, PLANTED);
        assert!(
            matches!(&answer, Err(error) if is_the_names(error)),
            "put back {name:?}: {answer:?}"
        );
        let answer = host.drive().drop_point(&mut lock, name, PLANTED);
        assert!(
            matches!(&answer, Err(error) if is_the_names(error)),
            "drop {name:?}: {answer:?}"
        );
    }
    assert_eq!(host.listing(), before, "the host changed");
}

/// An identity is 32 hexadecimal digits. A file name with anything else in
/// its place is not the name of a point.
#[test]
fn a_file_name_with_an_identity_of_another_form_is_not_on_the_list() {
    let host = Host::with_drive();
    let not_identities = [
        "0".repeat(31),
        "0".repeat(33),
        "g".repeat(32),
        String::new(),
    ];
    for identity in not_identities {
        let file_name = format!("point-{POINT}~{identity}.img");
        fs::write(host.directory().join(&file_name), b"not a point").unwrap();
        assert_eq!(listed(&host), [], "{file_name}");
        fs::remove_file(host.directory().join(&file_name)).unwrap();
    }
}

#[test]
fn a_drop_and_a_put_back_with_an_empty_identity_are_refused_and_change_nothing() {
    let host = with_point();
    let before = host.listing();
    let answer = drop_point_of(&host, POINT, "");
    assert!(matches!(answer, Err(DriveError::Unsafe)), "{answer:?}");
    let answer = drop_point_of(&host, "no-point", "");
    assert!(matches!(answer, Err(DriveError::Unsafe)), "{answer:?}");
    let mut lock = host.lock();
    let answer = host.drive().put_point_back(&mut lock, POINT, "");
    assert!(matches!(answer, Err(DriveError::Unsafe)), "{answer:?}");
    assert_eq!(host.listing(), before, "the host changed");
}

/// `point-<name>.img` names no identity, so it is not the drive's own
/// point: the list shows it with none, no call acts on it, and a drive
/// that holds it is not retired or discarded.
#[test]
fn a_file_with_no_identity_is_listed_as_not_the_drives_point_and_stays() {
    let host = Host::with_drive();
    clone_by_copy();
    let plain = host.directory().join("point-save-1.img");
    fs::write(&plain, b"not the drive's point").unwrap();
    let before = host.listing();
    let not_ours = (POINT.to_owned(), String::new());
    assert_eq!(listed(&host), std::slice::from_ref(&not_ours));
    let answer = put_back(&host, POINT);
    assert!(matches!(answer, Err(DriveError::Missing)), "{answer:?}");
    drop_point_of(&host, POINT, PLANTED).unwrap();
    let answer = host.retire(&[]);
    assert!(
        matches!(&answer, Err(error) if is_not_empty(error)),
        "retire: {answer:?}"
    );
    let answer = host.discard(&[]);
    assert!(
        matches!(&answer, Err(error) if is_not_empty(error)),
        "discard: {answer:?}"
    );
    assert_eq!(host.listing(), before, "the host changed");

    let identity = take_identity(&host, POINT);
    let both = [not_ours.clone(), (POINT.to_owned(), identity.clone())];
    assert_eq!(listed(&host), both);
    drop_point_of(&host, POINT, &identity).unwrap();
    assert_eq!(listed(&host), [not_ours]);
    assert_eq!(fs::read(&plain).unwrap(), b"not the drive's point");
}

/// Only another hand makes a second file under a name.
#[test]
fn two_points_under_one_name_are_both_listed_and_a_call_acts_on_the_one_it_names() {
    let host = with_point();
    let taken = identity_of(&host, POINT);
    let planted = host
        .directory()
        .join(format!("point-{POINT}~{PLANTED}.img"));
    fs::write(&planted, b"planted").unwrap();
    let both = [PLANTED, taken.as_str()].map(|id| (POINT.to_owned(), id.to_owned()));
    assert_eq!(listed(&host), both);
    let answer = take(&host, POINT);
    assert!(
        matches!(&answer, Err(error) if is_there_already(error)),
        "{answer:?}"
    );
    let answer = drop_point_of(&host, POINT, &"f".repeat(32));
    assert!(matches!(answer, Err(DriveError::OtherPoint)), "{answer:?}");

    let mut drive = host.drive();
    let mut lock = host.lock();
    drive.put_point_back(&mut lock, POINT, PLANTED).unwrap();
    assert_eq!(fs::read(host.file()).unwrap(), b"planted");
    drop(lock);
    drop_point_of(&host, POINT, PLANTED).unwrap();
    assert_eq!(listed(&host), [(POINT.to_owned(), taken.clone())]);
    fs::write(&planted, b"planted").unwrap();
    drop_point_of(&host, POINT, &taken).unwrap();
    assert_eq!(listed(&host), [(POINT.to_owned(), PLANTED.to_owned())]);
}

/// A take that failed after its rename answers no identity. The list shows
/// it, and the caller drops by that.
#[test]
fn a_take_that_failed_after_its_rename_leaves_one_point_that_the_list_shows() {
    let host = Host::with_drive();
    clone_by_copy();
    let mut lock = host.lock();
    FAIL_NEXT_DIRECTORY_SYNC.set(true);
    host.drive().take_point(&mut lock, POINT).unwrap_err();
    drop(lock);
    let points = listed(&host);
    assert_eq!(points.len(), 1, "{points:?}");
    let (name, identity) = &points[0];
    assert_eq!((name.as_str(), identity.len()), (POINT, 32));
    drop_point_of(&host, POINT, identity).unwrap();
    assert!(listed(&host).is_empty());
}

#[test]
fn a_take_that_gets_no_identity_fails_and_leaves_nothing() {
    let host = Host::with_drive();
    clone_by_copy();
    let before = host.listing();
    let mut lock = host.lock();
    FAIL_NEXT_IDENTITY.set(true);
    let answer = host.drive().take_point(&mut lock, POINT);
    let was_reached = !FAIL_NEXT_IDENTITY.take();
    assert!(matches!(&answer, Err(error) if is_io(error)), "{answer:?}");
    assert!(was_reached, "the take asked for no identity");
    assert_eq!(host.listing(), before, "the host changed");
}

#[test]
fn retire_of_a_link_to_a_directory_takes_the_link_only() {
    for name in [
        DISK_FILE_NAME,
        SAVE_COUNTER_FILE_NAME,
        SAVE_COUNTER_TEMPORARY_NAME,
        POINT_TEMPORARY_NAME,
        "record",
    ] {
        let host = Host::with_drive();
        fs::write(host.directory().join("record"), "kept").unwrap();
        let target = host.outside("target");
        fs::create_dir(&target).unwrap();
        fs::write(target.join("kept"), "kept").unwrap();
        let path = host.directory().join(name);
        let _ = fs::remove_file(&path);
        symlink(&target, &path).unwrap();
        host.retire(&["record"]).unwrap();
        assert!(
            host.drive().is_retired().unwrap() && !host.directory().exists(),
            "{name}"
        );
        assert_eq!(fs::read(target.join("kept")).unwrap(), b"kept", "{name}");
    }
}

/// Which flags the empty clone gets, for each pair of kinds. Every flag
/// but the one of no copy on write stays as it is.
#[cfg(target_os = "linux")]
#[test]
fn an_empty_clone_loses_the_no_copy_on_write_flag_when_its_source_has_none() {
    use rustix::fs::IFlags;

    let copied = IFlags::NODUMP;
    let not_copied = IFlags::NODUMP | IFlags::NOCOW;
    assert_eq!(flags_for_the_clone(copied, not_copied), Some(copied));
    // The flags are the clone's own: the source has none here.
    assert_eq!(
        flags_for_the_clone(IFlags::empty(), not_copied),
        Some(IFlags::NODUMP)
    );
    assert_eq!(flags_for_the_clone(copied, copied), None);
    assert_eq!(flags_for_the_clone(not_copied, not_copied), None);
    assert_eq!(flags_for_the_clone(not_copied, copied), None);
}

thread_local! {
    /// The path that [`take_the_temporary_name`] puts a directory at.
    static TEMPORARY_PATH: std::cell::RefCell<PathBuf> = std::cell::RefCell::default();
}

/// A clone that is refused, after which the temporary name cannot be
/// removed: the empty file at it is replaced by a directory.
fn take_the_temporary_name(source: &File, clone: &File) -> io::Result<()> {
    TEMPORARY_PATH.with_borrow(|path| {
        fs::remove_file(path)?;
        fs::create_dir(path)
    })?;
    refuse_the_clone(source, clone)
}

/// The answer is the failure of the step, and not that of the removal of
/// the temporary name after it.
#[test]
fn a_put_back_that_cannot_remove_the_temporary_name_answers_the_failure_of_its_step() {
    let host = with_point();
    write_later(&host);
    let old = id_of(&host.file());
    let bytes = fs::read(host.file()).unwrap();
    let point = fs::read(point_file(&host, POINT)).unwrap();
    let mut drive = host.drive();
    drive.prepare().unwrap();
    let mut lock = host.lock();
    TEMPORARY_PATH.set(temporary(&host));
    let stand_in: CloneInATest = take_the_temporary_name;
    CLONE_IN_A_TEST.set(Some(stand_in));

    let answer = drive.put_point_back(&mut lock, POINT, &identity_of(&host, POINT));
    assert!(
        matches!(&answer, Err(error) if is_the_refusal(error)),
        "{answer:?}"
    );
    assert!(temporary(&host).is_dir(), "the directory is gone");
    assert_eq!(id_of(&host.file()), old, "the file is another");
    assert_eq!(fs::read(host.file()).unwrap(), bytes);
    assert_eq!(fs::read(point_file(&host, POINT)).unwrap(), point);
    let mut want = names_with(&[POINT]);
    want.push(POINT_TEMPORARY_NAME.to_owned());
    want.sort();
    assert_eq!(names(&host), want);
    assert!(matches!(drive.pinned(), Err(DriveError::NotPrepared)));
}

/// Whether a run of the btrfs tests without their directory is a failure:
/// in CI, where the test dependencies are required, and where a lane sets a
/// policy on privilege that is not empty and not `0`.
fn the_directory_is_required(ci: bool, deps: bool, privilege: Option<&OsStr>) -> bool {
    let privilege = privilege.is_some_and(|value| !value.is_empty() && value != "0");
    ci || deps || privilege
}

#[test]
fn an_absent_btrfs_directory_is_a_failure_where_a_lane_requires_it() {
    let with = |value: &str| the_directory_is_required(false, false, Some(OsStr::new(value)));
    assert!(!the_directory_is_required(false, false, None));
    assert!(the_directory_is_required(true, false, None));
    assert!(the_directory_is_required(false, true, None));
    assert!(with("1"));
    assert!(with("unprivileged"));
    assert!(!with(""));
    assert!(!with("0"));
}

/// Each test of a real clone asks the guard of the module `cloning`. In a
/// process that requires privilege and names no directory, all five fail
/// there.
#[cfg(target_os = "linux")]
#[test]
fn each_test_of_a_real_clone_fails_where_privilege_is_required_with_no_directory() {
    let output = Command::new(std::env::current_exe().unwrap())
        .arg("file::tests::point::cloning::")
        .env_remove("CI")
        .env_remove("SPACE_CI_REQUIRE_TEST_DEPS")
        .env_remove("SPACE_NOCOW_TEST_BTRFS_DIR")
        .env_remove("RUST_TEST_NOCAPTURE")
        .env(pplx_space_test_env::REQUIRE_TEST_PRIVILEGE, "1")
        .output()
        .unwrap();
    let printed = String::from_utf8_lossy(&output.stdout);
    assert!(!output.status.success(), "{printed}");
    assert!(printed.contains("0 passed; 5 failed"), "{printed}");
    let refusal = "CI must provide the disposable NoCoW btrfs fixture";
    assert_eq!(printed.matches(refusal).count(), 5, "{printed}");
}

/// The calls with the clone of the OS, on a file system that clones.
/// They need the directory that the variable names, and CI gives it.
#[cfg(target_os = "linux")]
mod cloning {
    use pplx_space_test_env::REQUIRE_TEST_PRIVILEGE;
    use rustix::fs::{IFlags, ioctl_getflags, ioctl_setflags};

    use super::*;

    /// A root on the file system that clones, with nothing in it. `None`
    /// where the variable is not set and nothing requires it. Where a lane
    /// requires privilege, an absent directory is a failure, not a skip.
    fn host_that_clones() -> Option<Host> {
        let Some(root) = std::env::var_os("SPACE_NOCOW_TEST_BTRFS_DIR") else {
            let required = the_directory_is_required(
                std::env::var_os("CI").is_some(),
                std::env::var_os("SPACE_CI_REQUIRE_TEST_DEPS").is_some(),
                std::env::var_os(REQUIRE_TEST_PRIVILEGE).as_deref(),
            );
            assert!(
                !required,
                "CI must provide the disposable NoCoW btrfs fixture"
            );
            eprintln!("not opted in: set SPACE_NOCOW_TEST_BTRFS_DIR to a btrfs directory");
            return None;
        };
        let temp = tempfile::tempdir_in(root).unwrap();
        let root = temp.path().join("root");
        fs::create_dir(&root).unwrap();
        fs::create_dir(temp.path().join("outside")).unwrap();
        clone_as_the_drive_does();
        Some(Host { temp, root })
    }

    /// A drive on the file system that clones, that a guest wrote to.
    fn drive_that_clones() -> Option<Host> {
        let host = host_that_clones()?;
        host.create(size()).unwrap();
        write_at(&host, DATA);
        Some(host)
    }

    /// Writes to the drive's file as a guest does.
    fn write_at(host: &Host, bytes: &[u8]) {
        let file = OpenOptions::new().write(true).open(host.file()).unwrap();
        file.write_all_at(bytes, DATA_AT).unwrap();
        file.sync_all().unwrap();
    }

    fn is_not_copied_on_write(path: &Path) -> bool {
        let file = File::open(path).unwrap();
        ioctl_getflags(&file).unwrap().contains(IFlags::NOCOW)
    }

    #[test]
    fn a_point_that_is_a_clone_keeps_its_bytes_when_the_file_is_written() {
        let Some(host) = drive_that_clones() else {
            return;
        };
        let taken = fs::read(host.file()).unwrap();
        assert_eq!(take(&host, POINT).unwrap(), 0);
        assert_eq!(fs::read(point_file(&host, POINT)).unwrap(), taken);

        write_at(&host, LATER);
        assert_ne!(fs::read(host.file()).unwrap(), taken);
        assert_eq!(fs::read(point_file(&host, POINT)).unwrap(), taken);
        assert_eq!(names(&host), names_with(&[POINT]));
        assert_eq!(counter_of(&host), 1);
    }

    #[test]
    fn a_file_that_is_a_clone_of_its_point_shares_no_write_with_the_point() {
        let Some(host) = drive_that_clones() else {
            return;
        };
        let taken = fs::read(host.file()).unwrap();
        take(&host, POINT).unwrap();
        write_at(&host, LATER);
        let old = id_of(&host.file());

        assert_eq!(put_back(&host, POINT).unwrap(), 2);
        assert_eq!(fs::read(host.file()).unwrap(), taken);
        assert_ne!(id_of(&host.file()), old, "the file is the old one");

        write_at(&host, LATER);
        assert_ne!(fs::read(host.file()).unwrap(), taken);
        assert_eq!(fs::read(point_file(&host, POINT)).unwrap(), taken);
        assert_eq!(put_back(&host, POINT).unwrap(), 3);
        assert_eq!(fs::read(host.file()).unwrap(), taken);
    }

    #[test]
    fn take_put_back_list_and_drop_run_in_their_order_with_the_clone_of_the_os() {
        let Some(host) = drive_that_clones() else {
            return;
        };
        let mut lock = host.lock();
        let mut drive = host.drive();
        drive.prepare().unwrap();

        let synced = synced_by(|| {
            drive.take_point(&mut lock, POINT).unwrap();
        });
        let order = [id_of(&point_file(&host, POINT)), id_of(&host.directory())];
        assert_eq!(synced, order);
        assert_eq!(names_of(drive.points(&mut lock).unwrap()), [POINT]);

        let synced = synced_by(|| {
            drive
                .put_point_back(&mut lock, POINT, &identity_of(&host, POINT))
                .unwrap();
        });
        let order = [id_of(&host.file()), id_of(&host.directory())];
        assert_eq!(synced, order);
        assert!(matches!(drive.pinned(), Err(DriveError::NotPrepared)));
        assert_eq!(drive.prepare().unwrap().size(), size());
        assert_eq!(counter_of(&host), 2);
        assert_eq!(names(&host), names_with(&[POINT]));

        drive
            .drop_point(&mut lock, POINT, &identity_of(&host, POINT))
            .unwrap();
        assert!(drive.points(&mut lock).unwrap().is_empty());
        assert_eq!(names(&host), names_with(&[]));
        drive.retire(&mut lock, &[]).unwrap();
    }

    /// A file that is not copied on write is cloned only into a file of
    /// the same kind. The drive's directory is made to give new files the
    /// other kind, so the clone is of the same kind by the drive's act.
    #[test]
    fn a_file_that_is_not_copied_on_write_gets_a_point_and_a_new_file_of_its_kind() {
        let Some(host) = host_that_clones() else {
            return;
        };
        drop(host.lock());
        fs::create_dir(host.directory()).unwrap();
        let directory = File::open(host.directory()).unwrap();
        let flags = ioctl_getflags(&directory).unwrap();
        ioctl_setflags(&directory, flags & !IFlags::NOCOW).unwrap();
        let file = File::create(host.file()).unwrap();
        ioctl_setflags(&file, IFlags::NOCOW).unwrap();
        drop(file);
        host.create(size()).unwrap();
        write_at(&host, DATA);
        assert!(is_not_copied_on_write(&host.file()));
        let taken = fs::read(host.file()).unwrap();

        let answer = take(&host, POINT);
        assert!(matches!(answer, Ok(0)), "the take: {answer:?}");
        assert!(is_not_copied_on_write(&point_file(&host, POINT)));
        assert_eq!(fs::read(point_file(&host, POINT)).unwrap(), taken);

        write_at(&host, LATER);
        let answer = put_back(&host, POINT);
        assert!(matches!(answer, Ok(2)), "the put back: {answer:?}");
        assert!(is_not_copied_on_write(&host.file()));
        assert_eq!(fs::read(host.file()).unwrap(), taken);
        assert_eq!(fs::read(point_file(&host, POINT)).unwrap(), taken);
    }

    /// The other way round: a file that is copied on write, in a directory
    /// that was made to give new files the other kind after the file.
    #[test]
    fn a_file_that_is_copied_on_write_gets_a_point_in_a_directory_that_gives_the_other_kind() {
        let Some(host) = host_that_clones() else {
            return;
        };
        drop(host.lock());
        fs::create_dir(host.directory()).unwrap();
        let directory = File::open(host.directory()).unwrap();
        let flags = ioctl_getflags(&directory).unwrap();
        ioctl_setflags(&directory, flags & !IFlags::NOCOW).unwrap();
        host.create(size()).unwrap();
        write_at(&host, DATA);
        ioctl_setflags(&directory, flags | IFlags::NOCOW).unwrap();
        assert!(is_not_copied_on_write(&host.directory()));
        assert!(!is_not_copied_on_write(&host.file()));
        let taken = fs::read(host.file()).unwrap();

        let answer = take(&host, POINT);
        assert!(matches!(answer, Ok(0)), "the take: {answer:?}");
        assert!(!is_not_copied_on_write(&point_file(&host, POINT)));
        assert_eq!(fs::read(point_file(&host, POINT)).unwrap(), taken);

        write_at(&host, LATER);
        let answer = put_back(&host, POINT);
        assert!(matches!(answer, Ok(2)), "the put back: {answer:?}");
        assert!(!is_not_copied_on_write(&host.file()));
        assert_eq!(fs::read(host.file()).unwrap(), taken);
        assert_eq!(fs::read(point_file(&host, POINT)).unwrap(), taken);
    }
}
