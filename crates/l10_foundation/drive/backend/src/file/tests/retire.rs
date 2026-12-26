use super::discard::{discarded, is_not_empty, move_directory};
use super::*;
use crate::file::counter::SAVE_COUNTER_TEMPORARY_NAME;
use crate::file::{BEFORE_RETIRE_RECORDS, FAIL_NEXT_DIRECTORY_SYNC, POINT_TEMPORARY_NAME};

/// The names in the root when a drive is retired and gone: the records and
/// the kept directories stay.
const LEFT: [&str; 2] = [KEPT_DIRECTORY_NAME, RETIRED_DIRECTORY_NAME];

/// The names in the root, in order.
fn names_in_root(host: &Host) -> Vec<String> {
    names_in(&host.root)
}

/// `retire` on a host with one thing wrong: the answer, and that nothing on
/// the host changed.
fn assert_retire_refuses(
    case: &str,
    wrong: impl FnOnce(&mut Host),
    want: impl FnOnce(&DriveError) -> bool,
) {
    assert_retire_refuses_with(case, &[], wrong, want);
}

/// The same, for a `retire` that is given names of the caller's.
fn assert_retire_refuses_with(
    case: &str,
    others: &[&str],
    wrong: impl FnOnce(&mut Host),
    want: impl FnOnce(&DriveError) -> bool,
) {
    let mut host = Host::with_drive();
    wrong(&mut host);
    let before = host.listing();
    let error = host.retire(others).unwrap_err();
    assert!(want(&error), "{case}: {error:?}");
    assert_eq!(host.listing(), before, "{case}: the host changed");
}

#[test]
fn retire_takes_the_counter_the_file_and_the_directory() {
    let host = Host::with_drive();
    fs::write(host.directory().join(SAVE_COUNTER_TEMPORARY_NAME), "1").unwrap();
    fs::create_dir(host.root.join("drive-b")).unwrap();
    fs::write(host.outside("kept"), "kept").unwrap();
    host.retire(&[]).unwrap();
    assert_eq!(
        names_in_root(&host),
        [KEPT_DIRECTORY_NAME, RETIRED_DIRECTORY_NAME, "drive-b"]
    );
    assert_eq!(fs::read(host.outside("kept")).unwrap(), b"kept");
}

/// A drive that was never made is retired too: its name is used up.
#[test]
fn retire_of_a_drive_that_is_absent_writes_its_record_only() {
    let host = Host::empty();
    host.retire(&[]).unwrap();
    assert_eq!(names_in_root(&host), LEFT);
    assert!(host.drive().is_retired().unwrap());
}

/// What a `retire` or a `create` leaves that stops part of the way.
fn assert_retire_finishes(case: &str, part: impl FnOnce(&Host)) {
    let host = Host::with_drive();
    part(&host);
    host.retire(&[]).unwrap();
    assert_eq!(names_in_root(&host), LEFT, "{case}");
}

#[test]
fn retire_finishes_a_drive_that_is_there_in_part() {
    assert_retire_finishes("no counter", |host| {
        fs::remove_file(host.counter()).unwrap();
    });
    assert_retire_finishes("no file", |host| fs::remove_file(host.file()).unwrap());
    assert_retire_finishes("directory only", |host| {
        fs::remove_file(host.counter()).unwrap();
        fs::remove_file(host.file()).unwrap();
    });
}

#[test]
fn retire_refuses_a_symbolic_link_on_the_way_and_removes_nothing() {
    assert_retire_refuses(
        "directory is a link",
        |host| host.link_directory(),
        is_unsafe,
    );
    assert_retire_refuses("root is a link", Host::link_root, is_unsafe);
}

#[test]
fn retire_refuses_what_is_not_a_directory_and_removes_nothing() {
    assert_retire_refuses("file", |host| host.put_file_at_directory(), is_unsafe);
}

#[test]
fn retire_does_not_make_or_need_more_than_the_root() {
    let host = Host::bare();
    fs::remove_dir(&host.root).unwrap();
    let before = host.listing();
    let error = host.retire(&[]).unwrap_err();
    assert!(is_missing(&error), "{error:?}");
    assert_eq!(host.listing(), before);
}

/// A link at a name of the drive goes; what it leads to is not the drive's.
#[test]
fn retire_takes_a_symbolic_link_and_not_what_it_leads_to() {
    let host = Host::with_drive();
    host.link_file();
    fs::rename(host.counter(), host.outside("moved-counter")).unwrap();
    symlink(host.outside("moved-counter"), host.counter()).unwrap();
    host.retire(&[]).unwrap();
    assert_eq!(names_in_root(&host), LEFT);
    let moved = fs::read(host.outside("moved.img")).unwrap();
    assert_eq!(moved.len(), usize::try_from(SIZE_BYTES).unwrap());
    assert_eq!(fs::read(host.outside("moved-counter")).unwrap(), b"0\n");
}

#[test]
fn retire_leaves_a_second_name_of_the_file_as_it_is() {
    let host = Host::with_drive();
    fs::hard_link(host.file(), host.outside("second.img")).unwrap();
    let before = fs::read(host.outside("second.img")).unwrap();
    host.retire(&[]).unwrap();
    assert_eq!(names_in_root(&host), LEFT);
    assert_eq!(fs::read(host.outside("second.img")).unwrap(), before);
}

#[test]
fn retire_refuses_a_name_that_is_not_the_drives_and_removes_nothing() {
    assert_retire_refuses(
        "other name",
        |host| fs::write(host.directory().join("notes"), "not the drive's").unwrap(),
        |error| matches!(error, DriveError::Io(_)),
    );
}

#[test]
fn retire_takes_the_names_the_caller_keeps_in_the_directory() {
    let host = Host::with_drive();
    fs::write(host.directory().join("record"), "kept").unwrap();
    host.retire(&["record", "record.new"]).unwrap();
    assert_eq!(names_in_root(&host), LEFT);

    // What a `retire` leaves that stops after the file.
    let host = Host::with_drive();
    fs::write(host.directory().join("record"), "kept").unwrap();
    fs::remove_file(host.counter()).unwrap();
    fs::remove_file(host.file()).unwrap();
    host.retire(&["record"]).unwrap();
    assert_eq!(names_in_root(&host), LEFT);
}

/// A name of the caller's is taken out of the drive's directory only.
#[test]
fn retire_refuses_a_name_of_the_callers_that_is_not_one_name_and_removes_nothing() {
    for other in ["", ".", "..", "../beside", "a/b", "/beside", "a\0b"] {
        assert_retire_refuses_with(
            other,
            &[other],
            |host| fs::write(host.root.join("beside"), "not the drive's").unwrap(),
            is_unsafe,
        );
    }
}

/// A `retire` after another finds the directory gone.
#[test]
fn retires_at_the_same_time_all_pass() {
    let host = Host::with_drive();
    std::thread::scope(|scope| {
        let retires: Vec<_> = (0..8).map(|_| scope.spawn(|| host.retire(&[]))).collect();
        for retire in retires {
            retire.join().unwrap().unwrap();
        }
    });
    assert_eq!(names_in_root(&host), LEFT);
}

/// What `retire` leaves when it stops after its first step is a file with
/// no counter. No snapshot fits it, no raise passes on it, `create` gives
/// it no counter, and the next `retire` takes it.
#[test]
fn a_drive_that_lost_its_counter_is_held_until_it_is_retired() {
    let host = Host::with_drive();
    fs::remove_file(host.counter()).unwrap();
    let before = host.listing();
    let drive = host.drive();
    assert!(is_missing(&drive.save_counter().unwrap_err()));
    assert!(is_missing(&host.raise().unwrap_err()));
    assert!(is_missing(&drive.check_save_counter(0).unwrap_err()));
    host.create(size()).unwrap();
    assert_eq!(host.listing(), before);
    host.retire(&[]).unwrap();
    assert_eq!(names_in_root(&host), LEFT);
}

/// A directory cannot be removed as a name is, so it is looked for before
/// the record. One at the temporary name of a point would otherwise stop
/// `retire` after the counter and the file were gone.
#[test]
fn retire_refuses_a_directory_at_the_temporary_name_of_a_point_and_removes_nothing() {
    assert_retire_refuses(
        "at the temporary name",
        |host| fs::create_dir(host.directory().join(POINT_TEMPORARY_NAME)).unwrap(),
        is_unsafe,
    );
}

#[test]
fn retire_refuses_a_directory_at_the_file_or_another_name_and_removes_nothing() {
    assert_retire_refuses(
        "at the file",
        |host| host.put_directory_at_file(),
        is_unsafe,
    );
    assert_retire_refuses(
        "at the name of a new counter",
        |host| fs::create_dir(host.directory().join(SAVE_COUNTER_TEMPORARY_NAME)).unwrap(),
        is_unsafe,
    );
    assert_retire_refuses_with(
        "at a name of the caller's",
        &["record"],
        |host| fs::create_dir(host.directory().join("record")).unwrap(),
        is_unsafe,
    );
}

/// A `retire` that stops at the file, on a directory that came after its
/// checks: the counter went before it, and what the caller keeps is still
/// there. The drive then has no counter, so no snapshot fits it and
/// `create` gives it none.
#[test]
fn retire_leaves_a_directory_that_came_after_its_checks_and_no_counter_before_it() {
    let host = Host::with_drive();
    let file = host.file();
    BEFORE_RETIRE_RECORDS.set(Some(Box::new(move || {
        fs::remove_file(&file).unwrap();
        fs::create_dir(&file).unwrap();
    })));
    fs::write(host.directory().join("record"), "kept").unwrap();
    let error = host.retire(&["record"]).unwrap_err();
    assert!(matches!(error, DriveError::Io(_)), "{error:?}");
    assert_eq!(host.names(), [DISK_FILE_NAME, "record"]);
    assert!(fs::symlink_metadata(host.file()).unwrap().is_dir());
    assert!(host.drive().is_retired().unwrap());
}

/// The record of the drive.
fn record(host: &Host) -> PathBuf {
    host.root.join(RETIRED_DIRECTORY_NAME).join(DIRECTORY)
}

/// Writes the record of the drive by hand, as `retire` leaves it when it
/// stops after the record.
pub(super) fn write_record(host: &Host) {
    fs::create_dir(host.root.join(RETIRED_DIRECTORY_NAME)).unwrap();
    File::create(record(host)).unwrap();
}

/// The directories that a `retire` of a whole drive syncs, in order: the
/// record is durable before the first name of the drive goes, so the
/// directory of the records and the root that holds its name come before
/// the drive's directory is synced for the counter that is gone, and
/// the root at the end. The first two syncs are of the look for what a
/// `discard` left: the root, then the kept directory. The drive's
/// directory is synced before the record too, for a drop before this.
fn assert_retire_syncs_the_record_first(case: &str, host: &Host) {
    let directory = id_of(&host.directory());
    let mut lock = host.lock();
    let synced = synced_by(|| host.drive().retire(&mut lock, &[]).unwrap());
    let records = id_of(&host.root.join(RETIRED_DIRECTORY_NAME));
    let (kept, root) = (id_of(&host.kept()), id_of(&host.root));
    let want = [root, kept, directory, records, root, directory, root];
    assert_eq!(synced, want, "{case}");
}

#[test]
fn retire_syncs_the_records_and_the_root_before_the_drive_when_it_makes_the_records() {
    assert_retire_syncs_the_record_first("no directory of the records", &Host::with_drive());
}

/// A `retire` that made the directory of the records and stopped before
/// its sync of the root leaves that sync to the next one, which finds the
/// directory.
#[test]
fn retire_syncs_the_records_and_the_root_before_the_drive_when_it_finds_the_records() {
    let host = Host::with_drive();
    fs::create_dir(host.root.join(RETIRED_DIRECTORY_NAME)).unwrap();
    assert_retire_syncs_the_record_first("a directory of the records with no record", &host);

    let host = Host::with_drive();
    write_record(&host);
    assert_retire_syncs_the_record_first("the record is there", &host);
}

/// A `retire` that took the directory and stopped before its last sync of
/// the root leaves that sync to the next one, which syncs the root after
/// the record.
#[test]
fn a_repeat_of_retire_syncs_the_records_and_the_root() {
    let host = Host::with_drive();
    let mut lock = host.lock();
    host.drive().retire(&mut lock, &[]).unwrap();
    let synced = synced_by(|| host.drive().retire(&mut lock, &[]).unwrap());
    let records = id_of(&host.root.join(RETIRED_DIRECTORY_NAME));
    let (kept, root) = (id_of(&host.kept()), id_of(&host.root));
    assert_eq!(synced, [root, kept, records, root]);
}

/// Every call that makes, attaches or counts the drive answers `Missing`,
/// and nothing on the host changes.
fn assert_every_call_refuses(case: &str, host: &Host, want: impl Fn(&DriveError) -> bool) {
    let before = host.listing();
    let mut drive = host.drive();
    let error = host.create(size()).unwrap_err();
    assert!(want(&error), "{case}, create: {error:?}");
    let error = drive.prepare().unwrap_err();
    assert!(want(&error), "{case}, prepare: {error:?}");
    let error = drive.save_counter().unwrap_err();
    assert!(want(&error), "{case}, read: {error:?}");
    let error = host.raise().unwrap_err();
    assert!(want(&error), "{case}, raise: {error:?}");
    let error = drive.check_save_counter(0).unwrap_err();
    assert!(want(&error), "{case}, check: {error:?}");
    assert_eq!(host.listing(), before, "{case}: the host changed");
}

#[test]
fn retire_writes_a_private_record_outside_the_drives_directory() {
    let host = Host::with_drive();
    let other = FileDrive::new(&host.root, "drive-b", false).unwrap();
    assert!(!host.drive().is_retired().unwrap());
    host.retire(&[]).unwrap();
    assert!(host.drive().is_retired().unwrap());
    assert!(!other.is_retired().unwrap());
    let records = fs::symlink_metadata(host.root.join(RETIRED_DIRECTORY_NAME)).unwrap();
    assert!(records.is_dir());
    assert_eq!(records.mode() & 0o777, 0o700);
    let record = fs::symlink_metadata(record(&host)).unwrap();
    assert!(record.is_file());
    assert_eq!(
        (record.mode() & 0o7777, record.nlink(), record.len()),
        (0o600, 1, 0)
    );
}

#[test]
fn a_retired_drive_refuses_every_call_and_nothing_is_made() {
    let host = Host::with_drive();
    host.retire(&[]).unwrap();
    assert_every_call_refuses("retired", &host, is_missing);
}

#[test]
fn a_repeat_of_retire_passes_and_changes_nothing() {
    let host = Host::with_drive();
    host.retire(&[]).unwrap();
    let before = host.listing();
    host.retire(&[]).unwrap();
    assert_eq!(host.listing(), before);
}

/// What `retire` leaves when it stops after the record: a whole drive that
/// no call gives, until the next `retire` takes it.
#[test]
fn a_drive_with_a_record_is_held_until_retire_is_finished() {
    let host = Host::with_drive();
    write_record(&host);
    assert_every_call_refuses("record and a whole drive", &host, is_missing);
    host.retire(&[]).unwrap();
    assert_eq!(names_in_root(&host), LEFT);
}

/// What a `discard` leaves that stops after the move holds the drive's
/// bytes, and `retire` is the last call for the drive: it answers only
/// when they are gone. `part` is what the `discard`, or a repeat of it,
/// removed before it stopped.
fn assert_retire_removes_what_was_moved(case: &str, part: impl FnOnce(&Host)) {
    let host = Host::with_drive();
    fs::write(host.directory().join("record"), "kept").unwrap();
    move_directory(&host);
    part(&host);
    host.retire(&["record"]).unwrap();
    assert_eq!(names_in(&host.kept()), [LOCK_FILE_NAME], "{case}");
    assert_eq!(names_in_root(&host), LEFT, "{case}");
    assert!(host.drive().is_retired().unwrap(), "{case}");
}

#[test]
fn retire_removes_what_a_discard_that_stopped_left() {
    assert_retire_removes_what_was_moved("after the move", |_| {});
    assert_retire_removes_what_was_moved("the file only", |host| {
        fs::remove_file(discarded(host).join(SAVE_COUNTER_FILE_NAME)).unwrap();
        fs::remove_file(discarded(host).join("record")).unwrap();
    });
    assert_retire_removes_what_was_moved("an empty directory", |host| {
        fs::remove_dir_all(discarded(host)).unwrap();
        fs::create_dir(discarded(host)).unwrap();
    });
}

/// A `discard` that moved the directory and stopped before its sync of the
/// root leaves a move that a crash can undo. A `retire` under the same
/// lock syncs the root before it removes anything of what was moved. With
/// that sync failed, every name is still there and no record is written,
/// and the next `retire` finishes.
#[test]
fn a_retire_removes_nothing_of_what_was_moved_before_the_root_is_synced() {
    let host = Host::with_drive();
    fs::write(host.directory().join("record"), "kept").unwrap();
    let names = host.names();
    // The lock first: taking it syncs directories too.
    let mut lock = host.lock();
    move_directory(&host);
    FAIL_NEXT_DIRECTORY_SYNC.set(true);
    let error = host.drive().retire(&mut lock, &["record"]).unwrap_err();
    assert!(matches!(error, DriveError::Io(_)), "{error:?}");
    assert!(discarded(&host).is_dir(), "what was moved is gone");
    assert_eq!(names_in(&discarded(&host)), names);
    assert!(!host.drive().is_retired().unwrap());

    host.drive().retire(&mut lock, &["record"]).unwrap();
    assert_eq!(names_in(&host.kept()), [LOCK_FILE_NAME]);
    assert_eq!(names_in_root(&host), LEFT);
    assert!(host.drive().is_retired().unwrap());
}

/// A record beside what a `discard` left: the drive is retired for every
/// call, and the next `retire` removes what is left.
#[test]
fn a_repeat_of_retire_removes_what_a_discard_that_stopped_left() {
    let host = Host::with_drive();
    move_directory(&host);
    write_record(&host);
    assert_every_call_refuses("a record and a moved drive", &host, is_missing);
    host.retire(&[]).unwrap();
    assert_eq!(names_in(&host.kept()), [LOCK_FILE_NAME]);
    assert_eq!(names_in_root(&host), LEFT);
}

/// A name in what was moved that this `retire` was not given stops it
/// before the record, so the drive is not retired. A `retire` that is
/// given the name finishes.
#[test]
fn a_retire_that_cannot_remove_what_a_discard_left_fails_and_writes_no_record() {
    let host = Host::with_drive();
    fs::write(host.directory().join("record"), "kept").unwrap();
    move_directory(&host);
    let error = host.retire(&[]).unwrap_err();
    assert!(is_not_empty(&error), "{error:?}");
    assert_eq!(names_in(&discarded(&host)), ["record"]);
    assert_eq!(names_in_root(&host), [KEPT_DIRECTORY_NAME]);
    assert!(!host.drive().is_retired().unwrap());

    host.retire(&["record"]).unwrap();
    assert_eq!(names_in(&host.kept()), [LOCK_FILE_NAME]);
    assert_eq!(names_in_root(&host), LEFT);
}

/// What `retire` refuses in the drive's directory, it refuses before it
/// removes what a `discard` left; and a name at the place of the move that
/// is not a directory is not the backend's to remove.
#[test]
fn retire_refuses_before_it_removes_what_a_discard_left() {
    assert_retire_refuses(
        "a name that is not the drive's",
        |host| {
            fs::write(host.directory().join("notes"), "not the drive's").unwrap();
            fs::create_dir(discarded(host)).unwrap();
        },
        is_not_empty,
    );
    assert_retire_refuses(
        "a file at the place of the move",
        |host| fs::write(discarded(host), "").unwrap(),
        is_unsafe,
    );
}

/// A handle that pinned the file before the record was written: `check`
/// refuses it from the record on, also while the file is there, and the
/// pin stays. A handle that pinned nothing gets the answer it got before.
#[test]
fn check_refuses_a_retired_drive_while_its_file_is_there() {
    let host = Host::with_drive();
    let mut drive = host.drive();
    drive.prepare().unwrap();
    let pinned = pinned_inode(&drive);
    drive.check().unwrap();
    write_record(&host);
    let before = host.listing();
    let error = drive.check().unwrap_err();
    assert!(is_missing(&error), "{error:?}");
    assert_eq!(pinned_inode(&drive), pinned, "the pin moved");
    assert!(matches!(host.drive().check(), Err(DriveError::NotPrepared)));
    assert_eq!(host.listing(), before, "the host changed");
}

/// A handle that pinned the file before the drive was retired through
/// another handle: `prepare` refuses it as it refuses a new handle, and
/// does not answer from the pin. The pin stays until `release`.
#[test]
fn prepare_refuses_a_retired_drive_on_a_handle_that_pinned_it_before() {
    let host = Host::with_drive();
    let mut drive = host.drive();
    let attachment = drive.prepare().unwrap();
    assert_eq!(drive.prepare().unwrap(), attachment, "before the record");
    let pinned = pinned_inode(&drive);
    host.retire(&[]).unwrap();
    let before = host.listing();
    let error = drive.prepare().unwrap_err();
    assert!(is_missing(&error), "{error:?}");
    assert_eq!(pinned_inode(&drive), pinned, "the pin moved");
    drive.release().unwrap();
    let error = drive.prepare().unwrap_err();
    assert!(is_missing(&error), "after release: {error:?}");
    assert_eq!(host.listing(), before, "the host changed");
}

/// With the file pinned too, a place of the records that cannot be
/// trusted is not read as "not retired".
#[test]
fn prepare_on_a_handle_that_pinned_fails_when_the_records_are_not_a_directory() {
    let host = Host::with_drive();
    let mut drive = host.drive();
    drive.prepare().unwrap();
    let pinned = pinned_inode(&drive);
    fs::write(host.root.join(RETIRED_DIRECTORY_NAME), "").unwrap();
    let before = host.listing();
    let error = drive.prepare().unwrap_err();
    assert!(is_unsafe(&error), "{error:?}");
    assert_eq!(pinned_inode(&drive), pinned, "the pin moved");
    assert_eq!(host.listing(), before, "the host changed");
}

/// A root that takes no change of its names stops `retire` at its last
/// step, with the drive gone and the empty directory there. No mode stops
/// root, so as root this test is skipped, with a line that says so.
#[test]
fn a_retire_that_cannot_remove_the_directory_fails_and_the_next_one_finishes() {
    if !pplx_space_test_env::unprivileged_or_skip("be refused a new name in a directory") {
        return;
    }
    let host = Host::with_drive();
    // The records are there, so the root needs a new name for nothing.
    let beside = FileDrive::new(&host.root, "drive-b", false).unwrap();
    let mut lock_beside = beside.lock().unwrap();
    beside.retire(&mut lock_beside, &[]).unwrap();
    let mut lock = host.lock();

    let open = fs::metadata(&host.root).unwrap().permissions();
    fs::set_permissions(&host.root, fs::Permissions::from_mode(0o500)).unwrap();
    let stopped = fs::create_dir(host.root.join("probe")).is_err();
    let answer = stopped.then(|| host.drive().retire(&mut lock, &[]));
    fs::set_permissions(&host.root, open).unwrap();
    // After the mode is back: a failure here leaves a root that the end of
    // the test can remove.
    let Some(answer) = answer else {
        panic!("the mode did not stop a new name in the root");
    };

    let error = answer.unwrap_err();
    assert!(
        matches!(&error, DriveError::Io(error) if error.kind() == std::io::ErrorKind::PermissionDenied),
        "{error:?}"
    );
    assert!(host.drive().is_retired().unwrap());
    assert_eq!(host.names(), [""; 0]);
    drop(lock);
    assert_every_call_refuses("record and an empty directory", &host, is_missing);
    host.retire(&[]).unwrap();
    assert_eq!(names_in_root(&host), LEFT);
}

/// A drive with one thing wrong about its record: every call and `retire`
/// answer `Unsafe`, and nothing on the host changed.
fn assert_record_refuses(case: &str, wrong: impl FnOnce(&Host)) {
    let host = Host::with_drive();
    wrong(&host);
    assert_every_call_refuses(case, &host, is_unsafe);
    let before = host.listing();
    assert!(is_unsafe(&host.drive().is_retired().unwrap_err()), "{case}");
    assert!(is_unsafe(&host.retire(&[]).unwrap_err()), "{case}");
    assert_eq!(host.listing(), before, "{case}: the host changed");
}

/// A record that cannot be trusted is not read as "not retired".
#[test]
fn a_record_that_is_not_one_regular_file_refuses_every_call_and_retire() {
    let records = |host: &Host| host.root.join(RETIRED_DIRECTORY_NAME);
    assert_record_refuses("the records are a link", |host| {
        fs::create_dir(host.outside("records")).unwrap();
        symlink(host.outside("records"), records(host)).unwrap();
    });
    assert_record_refuses("the records are a file", |host| {
        fs::write(records(host), "").unwrap();
    });
    assert_record_refuses("the record is a link", |host| {
        fs::create_dir(records(host)).unwrap();
        fs::write(host.outside("record"), "").unwrap();
        symlink(host.outside("record"), record(host)).unwrap();
    });
    assert_record_refuses("the record is a directory", |host| {
        fs::create_dir_all(record(host)).unwrap();
    });
    // An open that waits for a writer of the pipe would wait for ever.
    assert_record_refuses("the record is a pipe", |host| {
        fs::create_dir(records(host)).unwrap();
        nix::unistd::mkfifo(record(host).as_path(), Mode::S_IRUSR | Mode::S_IWUSR).unwrap();
    });
    // The open itself refuses a socket.
    assert_record_refuses("the record is a socket", |host| {
        fs::create_dir(records(host)).unwrap();
        drop(UnixListener::bind(record(host)).unwrap());
    });
    assert_record_refuses("the record has a second name", |host| {
        write_record(host);
        fs::hard_link(record(host), host.outside("second")).unwrap();
    });
}

#[test]
fn is_retired_needs_the_root_and_makes_nothing() {
    let host = Host::bare();
    let before = host.listing();
    assert!(!host.drive().is_retired().unwrap());
    assert_eq!(host.listing(), before);
    fs::remove_dir(&host.root).unwrap();
    assert!(is_missing(&host.drive().is_retired().unwrap_err()));
}

#[test]
fn new_refuses_the_name_of_the_records() {
    let host = Host::empty();
    let error = FileDrive::new(&host.root, RETIRED_DIRECTORY_NAME, false).unwrap_err();
    assert!(is_unsafe(&error), "{error:?}");
}

/// A `create` and a `retire` of one drive at the same time: the `retire`
/// passes, and nothing is left under the retired name.
#[test]
fn a_create_at_the_same_time_as_a_retire_leaves_nothing() {
    for _ in 0..40 {
        let host = Host::empty();
        std::thread::scope(|scope| {
            let create = scope.spawn(|| host.create(size()));
            let retire = scope.spawn(|| host.retire(&[]));
            retire.join().unwrap().unwrap();
            // It made the drive before the record, or it was refused.
            if let Err(error) = create.join().unwrap() {
                assert!(is_missing(&error), "{error:?}");
            }
        });
        assert!(host.drive().is_retired().unwrap());
        assert_eq!(names_in_root(&host), LEFT);
    }
}

/// What the caller keeps beside the lock outlives the drive.
#[test]
fn retire_leaves_the_kept_directory_and_what_the_caller_keeps_in_it() {
    let host = Host::with_drive();
    fs::write(host.kept().join("callers"), "7").unwrap();
    let kept: Vec<_> = host
        .listing()
        .into_iter()
        .filter(|entry| entry.path.starts_with(host.kept()))
        .collect();
    assert_eq!(kept.len(), 3, "the directory, the lock file, the caller's");
    host.retire(&[]).unwrap();
    host.retire(&[]).unwrap();
    let after: Vec<_> = host
        .listing()
        .into_iter()
        .filter(|entry| entry.path.starts_with(host.kept()))
        .collect();
    assert_eq!(after, kept);
}
