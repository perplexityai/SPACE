use std::io;

use super::*;
use crate::file::FAIL_NEXT_DIRECTORY_SYNC;
use crate::file::counter::SAVE_COUNTER_TEMPORARY_NAME;

/// The names in the root when a drive is discarded: the kept directories
/// only, and no record.
const LEFT: [&str; 1] = [KEPT_DIRECTORY_NAME];

/// The place of the drive's directory after the move.
pub(super) fn discarded(host: &Host) -> PathBuf {
    host.kept().join(DISCARDED_DIRECTORY_NAME)
}

/// Moves the drive's directory as `discard` does, and removes nothing: what
/// a `discard` leaves that stops after the move.
pub(super) fn move_directory(host: &Host) {
    fs::rename(host.directory(), discarded(host)).unwrap();
}

/// The answer of `create` to what a `discard` moved and did not remove.
fn is_unfinished_discard(error: &DriveError) -> bool {
    matches!(error, DriveError::Io(error) if error.kind() == io::ErrorKind::ResourceBusy)
}

pub(super) fn is_not_empty(error: &DriveError) -> bool {
    matches!(error, DriveError::Io(error) if error.kind() == io::ErrorKind::DirectoryNotEmpty)
}

fn is_attached_once(error: &DriveError) -> bool {
    matches!(error, DriveError::Io(error) if error.kind() == io::ErrorKind::ResourceBusy)
}

/// Every call finds no drive and no retired one, and nothing on the host
/// changes.
fn assert_no_drive(case: &str, host: &Host) {
    let before = host.listing();
    let mut drive = host.drive();
    assert!(is_missing(&drive.prepare().unwrap_err()), "{case}, prepare");
    assert!(
        is_missing(&drive.save_counter().unwrap_err()),
        "{case}, read"
    );
    assert!(is_missing(&host.raise().unwrap_err()), "{case}, raise");
    assert!(
        is_missing(&drive.check_save_counter(0).unwrap_err()),
        "{case}, check"
    );
    assert!(!drive.is_retired().unwrap(), "{case}, retired");
    assert_eq!(host.listing(), before, "{case}: the host changed");
}

/// `discard` on a drive with one thing wrong: the answer, and that nothing
/// on the host changed.
fn assert_discard_refuses(
    case: &str,
    others: &[&str],
    wrong: impl FnOnce(&mut Host),
    want: impl FnOnce(&DriveError) -> bool,
) {
    let mut host = Host::with_drive();
    wrong(&mut host);
    let before = host.listing();
    let error = host.discard(others).unwrap_err();
    assert!(want(&error), "{case}: {error:?}");
    assert_eq!(host.listing(), before, "{case}: the host changed");
}

#[test]
fn discard_takes_the_drive_and_what_the_caller_keeps_in_it_and_no_more() {
    let host = Host::with_drive();
    fs::write(host.directory().join(SAVE_COUNTER_TEMPORARY_NAME), "1").unwrap();
    fs::write(host.directory().join("record"), "kept").unwrap();
    fs::create_dir(host.root.join("drive-b")).unwrap();
    fs::write(host.outside("kept"), "kept").unwrap();
    fs::write(host.kept().join("callers"), "7").unwrap();
    host.discard(&["record", "record.new"]).unwrap();
    assert_eq!(names_in(&host.root), [KEPT_DIRECTORY_NAME, "drive-b"]);
    assert_eq!(names_in(&host.kept()), ["callers", LOCK_FILE_NAME]);
    assert_eq!(fs::read(host.kept().join("callers")).unwrap(), b"7");
    assert_eq!(fs::read(host.outside("kept")).unwrap(), b"kept");
    assert_no_drive("discarded", &host);
}

/// The name is not used up: the next `create` makes a new drive, with no
/// data of the old one and a counter that starts again.
#[test]
fn a_create_after_a_discard_makes_a_new_drive() {
    let host = Host::with_drive();
    assert_eq!(host.raise().unwrap(), 1);
    fs::write(host.directory().join("record"), "kept").unwrap();
    host.discard(&["record"]).unwrap();
    host.create(size()).unwrap();
    assert_eq!(host.names(), [DISK_FILE_NAME, SAVE_COUNTER_FILE_NAME]);
    let drive = host.drive();
    assert_eq!(drive.save_counter().unwrap(), 0);
    let file = fs::read(host.file()).unwrap();
    assert_eq!(file, vec![0; usize::try_from(SIZE_BYTES).unwrap()]);
}

/// The move is durable before the removal starts, and the removal before
/// `discard` returns: after the move the root, which lost the name, and
/// the kept directory, which got it; after the removal the kept directory.
/// The first two syncs are of the look for what an earlier `discard` left:
/// the root, then the kept directory.
#[test]
fn discard_syncs_the_root_and_the_kept_directory_after_the_move_and_after_the_removal() {
    let host = Host::with_drive();
    let mut lock = host.lock();
    let synced = directories_synced_by(|| host.drive().discard(&mut lock, &[]).unwrap());
    let (kept, root) = (directory_id(&host.kept()), directory_id(&host.root));
    assert_eq!(synced, [root, kept, root, kept, kept]);
}

/// A `discard` that moved the directory and stopped before its sync of the
/// root leaves a move that a crash can undo. The next one can run under
/// the same lock, so no `lock` syncs for it: it syncs the root before it
/// removes anything of what was moved. With that sync failed, every name
/// is still there, and the one after it finishes.
#[test]
fn a_discard_removes_nothing_of_what_was_moved_before_the_root_is_synced() {
    let host = Host::with_drive();
    fs::write(host.directory().join("record"), "kept").unwrap();
    let names = host.names();
    // The lock first: taking it syncs directories too.
    let mut lock = host.lock();
    move_directory(&host);
    FAIL_NEXT_DIRECTORY_SYNC.set(true);
    let error = host.drive().discard(&mut lock, &["record"]).unwrap_err();
    assert!(matches!(error, DriveError::Io(_)), "{error:?}");
    assert!(discarded(&host).is_dir(), "what was moved is gone");
    assert_eq!(names_in(&discarded(&host)), names);

    host.drive().discard(&mut lock, &["record"]).unwrap();
    assert_eq!(names_in(&host.kept()), [LOCK_FILE_NAME]);
    assert_eq!(names_in(&host.root), LEFT);
}

/// A `discard` that moved or removed and stopped before its sync leaves
/// that sync to the next one, which finds no drive. The next one can run
/// under the same lock, so no `lock` syncs for it. The root comes first,
/// before the look for what was moved.
#[test]
fn a_discard_that_finds_no_drive_syncs_the_kept_directory_and_the_root() {
    let second = Host::with_drive();
    second.discard(&[]).unwrap();
    let moved = Host::with_drive();
    move_directory(&moved);
    let cases = [
        ("a second discard", second),
        ("after the move", moved),
        ("never made", Host::empty()),
    ];
    for (case, host) in cases {
        let mut lock = host.lock();
        let synced = directories_synced_by(|| host.drive().discard(&mut lock, &[]).unwrap());
        let (kept, root) = (directory_id(&host.kept()), directory_id(&host.root));
        assert_eq!(synced, [root, kept, root], "{case}");
    }
}

#[test]
fn a_repeat_of_discard_passes_and_changes_nothing() {
    let host = Host::with_drive();
    host.discard(&[]).unwrap();
    let before = host.listing();
    host.discard(&[]).unwrap();
    assert_eq!(host.listing(), before);
}

#[test]
fn discard_of_a_drive_that_was_never_made_passes_and_makes_nothing() {
    let host = Host::empty();
    let before = host.listing();
    host.discard(&["record"]).unwrap();
    assert_eq!(host.listing(), before);
}

/// The caller's mark that a guest ran on the drive, whatever is at its
/// name, and also when the caller gives the name as one of its own.
#[test]
fn discard_refuses_a_drive_that_was_attached_once_and_removes_nothing() {
    let mark = |host: &Host| host.directory().join(ATTACHED_ONCE_FILE_NAME);
    assert_discard_refuses(
        "a file",
        &[],
        |host| fs::write(mark(host), "").unwrap(),
        is_attached_once,
    );
    assert_discard_refuses(
        "a file, and the name is given",
        &[ATTACHED_ONCE_FILE_NAME],
        |host| fs::write(mark(host), "").unwrap(),
        is_attached_once,
    );
    assert_discard_refuses(
        "a link to nothing",
        &[],
        |host| symlink(host.outside("absent"), mark(host)).unwrap(),
        is_attached_once,
    );
    assert_discard_refuses(
        "a directory",
        &[],
        |host| fs::create_dir(mark(host)).unwrap(),
        is_attached_once,
    );
    // Not only the mark stops it: a drive that is there in part has it too.
    assert_discard_refuses(
        "no file and no counter",
        &[],
        |host| {
            fs::remove_file(host.file()).unwrap();
            fs::remove_file(host.counter()).unwrap();
            fs::write(mark(host), "").unwrap();
        },
        is_attached_once,
    );
}

/// A retired drive is `retire`'s to finish: its name stays used up.
#[test]
fn discard_refuses_a_retired_drive_and_changes_nothing() {
    let host = Host::with_drive();
    host.retire(&[]).unwrap();
    let before = host.listing();
    assert!(is_missing(&host.discard(&[]).unwrap_err()));
    assert_eq!(host.listing(), before);

    // What `retire` leaves when it stops after the record.
    assert_discard_refuses(
        "a record and a whole drive",
        &[],
        |host| {
            fs::create_dir(host.root.join(RETIRED_DIRECTORY_NAME)).unwrap();
            File::create(host.root.join(RETIRED_DIRECTORY_NAME).join(DIRECTORY)).unwrap();
        },
        is_missing,
    );
}

#[test]
fn discard_refuses_a_name_that_is_not_the_drives_and_removes_nothing() {
    assert_discard_refuses(
        "other name",
        &["record"],
        |host| fs::write(host.directory().join("notes"), "not the drive's").unwrap(),
        |error| matches!(error, DriveError::Io(error) if error.kind() == io::ErrorKind::DirectoryNotEmpty),
    );
}

/// A directory in the drive's directory cannot be removed after the move,
/// so it is looked for before it.
#[test]
fn discard_refuses_a_directory_at_a_name_in_the_drive_and_removes_nothing() {
    assert_discard_refuses(
        "at the file",
        &[],
        |host| host.put_directory_at_file(),
        is_unsafe,
    );
    assert_discard_refuses(
        "at a name of the caller's",
        &["record"],
        |host| fs::create_dir(host.directory().join("record")).unwrap(),
        is_unsafe,
    );
}

/// A name of the caller's is taken out of the drive's directory only.
#[test]
fn discard_refuses_a_name_of_the_callers_that_is_not_one_name_and_removes_nothing() {
    for other in ["", ".", "..", "../beside", "a/b", "/beside", "a\0b"] {
        assert_discard_refuses(
            other,
            &[other],
            |host| fs::write(host.root.join("beside"), "not the drive's").unwrap(),
            is_unsafe,
        );
    }
}

#[test]
fn discard_refuses_a_symbolic_link_on_the_way_and_what_is_not_a_directory() {
    assert_discard_refuses(
        "directory is a link",
        &[],
        |host| host.link_directory(),
        is_unsafe,
    );
    assert_discard_refuses("root is a link", &[], Host::link_root, is_unsafe);
    assert_discard_refuses(
        "a file at the directory",
        &[],
        |host| host.put_file_at_directory(),
        is_unsafe,
    );
}

/// The lock is held from before, so the answer is `discard`'s own.
#[test]
fn discard_needs_the_root_and_makes_nothing() {
    let host = Host::with_drive();
    let mut lock = host.lock();
    fs::rename(&host.root, host.outside("moved-root")).unwrap();
    let before = host.listing();
    let error = host.drive().discard(&mut lock, &[]).unwrap_err();
    assert!(is_missing(&error), "{error:?}");
    assert_eq!(host.listing(), before);
}

/// A link at a name of the drive goes; what it leads to is not the drive's.
/// A second name of the file is another's too.
#[test]
fn discard_takes_a_symbolic_link_and_not_what_it_leads_to() {
    let host = Host::with_drive();
    fs::hard_link(host.file(), host.outside("second.img")).unwrap();
    host.link_file();
    fs::rename(host.counter(), host.outside("moved-counter")).unwrap();
    symlink(host.outside("moved-counter"), host.counter()).unwrap();
    host.discard(&[]).unwrap();
    assert_eq!(names_in(&host.root), LEFT);
    assert_eq!(names_in(&host.kept()), [LOCK_FILE_NAME]);
    for name in ["moved.img", "second.img"] {
        let kept = fs::read(host.outside(name)).unwrap();
        assert_eq!(kept.len(), usize::try_from(SIZE_BYTES).unwrap(), "{name}");
    }
    assert_eq!(fs::read(host.outside("moved-counter")).unwrap(), b"0\n");
}

/// What `discard` leaves when it stops after the move: no drive, for every
/// call, and the next `discard` removes the rest.
#[test]
fn a_discard_that_stopped_after_the_move_is_done_and_the_next_one_finishes() {
    let host = Host::with_drive();
    fs::write(host.directory().join("record"), "kept").unwrap();
    move_directory(&host);
    assert_eq!(names_in(&host.root), LEFT);
    assert_no_drive("moved", &host);
    host.discard(&["record"]).unwrap();
    assert_eq!(names_in(&host.kept()), [LOCK_FILE_NAME]);
    assert_eq!(names_in(&host.root), LEFT);
}

/// A `create` between the two is refused and makes nothing: the bytes of
/// the old drive are on the host, and a drive made beside them would hide
/// them from a caller that looks at the root. The `discard` ends that.
#[test]
fn a_create_after_a_discard_that_stopped_is_refused_until_the_discard_is_finished() {
    let host = Host::with_drive();
    fs::write(host.directory().join("record"), "kept").unwrap();
    move_directory(&host);
    let before = host.listing();
    let error = host.create(size()).unwrap_err();
    assert!(is_unfinished_discard(&error), "{error:?}");
    assert_eq!(host.listing(), before, "the host changed");

    host.discard(&["record"]).unwrap();
    host.create(size()).unwrap();
    assert_eq!(host.names(), [DISK_FILE_NAME, SAVE_COUNTER_FILE_NAME]);
}

/// The look for what a `discard` left is the one `discard` makes: a name
/// there that is not a directory is not the backend's.
#[test]
fn create_refuses_what_is_not_a_directory_at_the_place_of_the_move() {
    assert_create_refuses(
        "a file",
        Host::empty(),
        |host| fs::write(discarded(host), "").unwrap(),
        is_unsafe,
    );
}

/// What a `discard` left in the kept directory goes also when the drive
/// has a record, and the retired drive is refused as before.
#[test]
fn a_discard_of_a_retired_drive_removes_what_an_earlier_one_moved() {
    let host = Host::with_drive();
    move_directory(&host);
    retire::write_record(&host);
    assert!(is_missing(&host.discard(&[]).unwrap_err()));
    assert_eq!(names_in(&host.kept()), [LOCK_FILE_NAME]);
    assert_eq!(
        names_in(&host.root),
        [KEPT_DIRECTORY_NAME, RETIRED_DIRECTORY_NAME]
    );
}

/// The move is into the kept directory by its open descriptor, and what
/// is at the name there must be a directory of the backend's.
#[test]
fn discard_refuses_what_is_not_a_directory_at_the_place_of_the_move() {
    assert_discard_refuses(
        "a file",
        &[],
        |host| fs::write(discarded(host), "").unwrap(),
        is_unsafe,
    );
    assert_discard_refuses(
        "a link to a directory",
        &[],
        |host| {
            fs::create_dir(host.outside("elsewhere")).unwrap();
            fs::write(host.outside("elsewhere").join(DISK_FILE_NAME), "kept").unwrap();
            symlink(host.outside("elsewhere"), discarded(host)).unwrap();
        },
        is_unsafe,
    );
}

/// A name in what was moved that this `discard` was not given stops the
/// removal, and a `discard` that is given the name finishes it. No drive
/// can be beside what was moved: `create` refuses until it is gone.
#[test]
fn a_discard_that_cannot_finish_an_earlier_one_fails_until_it_is_given_the_name() {
    let host = Host::with_drive();
    fs::write(host.directory().join("record"), "kept").unwrap();
    move_directory(&host);
    let error = host.discard(&[]).unwrap_err();
    assert!(is_not_empty(&error), "{error:?}");
    assert_eq!(names_in(&discarded(&host)), ["record"]);

    host.discard(&["record"]).unwrap();
    assert_eq!(names_in(&host.kept()), [LOCK_FILE_NAME]);
    assert_eq!(names_in(&host.root), LEFT);
}

/// A root that takes no change of its names stops `discard` at the move,
/// and the drive is as it was. No mode stops root, so as root this test is
/// skipped, with a line that says so.
#[test]
fn a_discard_that_cannot_move_the_directory_fails_and_changes_nothing() {
    if !pplx_space_test_env::unprivileged_or_skip("be refused a new name in a directory") {
        return;
    }
    let host = Host::with_drive();
    fs::write(host.directory().join("record"), "kept").unwrap();
    let mut lock = host.lock();

    let open = fs::metadata(&host.root).unwrap().permissions();
    fs::set_permissions(&host.root, fs::Permissions::from_mode(0o500)).unwrap();
    let stopped = fs::create_dir(host.root.join("probe")).is_err();
    let before = host.listing();
    let answer = stopped.then(|| host.drive().discard(&mut lock, &["record"]));
    let after = host.listing();
    fs::set_permissions(&host.root, open).unwrap();
    // After the mode is back: a failure here leaves a root that the end of
    // the test can remove.
    let Some(answer) = answer else {
        panic!("the mode did not stop a new name in the root");
    };

    let error = answer.unwrap_err();
    assert!(
        matches!(&error, DriveError::Io(error) if error.kind() == io::ErrorKind::PermissionDenied),
        "{error:?}"
    );
    assert_eq!(after, before);
    let mut drive = host.drive();
    assert_eq!(drive.prepare().unwrap().size(), size());
}

/// A look for the mark that fails is not read as "never attached". No mode
/// stops root, so as root this test is skipped, with a line that says so.
#[test]
fn a_discard_that_cannot_look_for_the_mark_fails_and_changes_nothing() {
    if !pplx_space_test_env::unprivileged_or_skip("be refused a look at a name in a directory") {
        return;
    }
    let host = Host::with_drive();
    let mut lock = host.lock();

    let open = fs::metadata(host.directory()).unwrap().permissions();
    // The names can be read, and nothing can be asked about one of them.
    fs::set_permissions(host.directory(), fs::Permissions::from_mode(0o600)).unwrap();
    let stopped = fs::symlink_metadata(host.file()).is_err();
    let answer = stopped.then(|| host.drive().discard(&mut lock, &[]));
    fs::set_permissions(host.directory(), open).unwrap();
    // After the mode is back: a failure here leaves a directory that the
    // end of the test can remove.
    let Some(answer) = answer else {
        panic!("the mode did not stop a look at a name");
    };

    let error = answer.unwrap_err();
    assert!(
        matches!(&error, DriveError::Io(error) if error.kind() == io::ErrorKind::PermissionDenied),
        "{error:?}"
    );
    assert_eq!(names_in(&host.root), [KEPT_DIRECTORY_NAME, DIRECTORY]);
    assert_eq!(host.names(), [DISK_FILE_NAME, SAVE_COUNTER_FILE_NAME]);
    assert_eq!(names_in(&host.kept()), [LOCK_FILE_NAME]);
}

/// A `create` and a `discard` of one drive at the same time: each is whole.
/// The drive is there with its counter, or nothing of it is.
#[test]
fn a_create_at_the_same_time_as_a_discard_leaves_a_whole_drive_or_none() {
    for _ in 0..40 {
        let host = Host::empty();
        std::thread::scope(|scope| {
            let create = scope.spawn(|| host.create(size()));
            let discard = scope.spawn(|| host.discard(&[]));
            create.join().unwrap().unwrap();
            discard.join().unwrap().unwrap();
        });
        assert_eq!(names_in(&host.kept()), [LOCK_FILE_NAME]);
        if names_in(&host.root) == LEFT {
            continue;
        }
        assert_eq!(names_in(&host.root), [KEPT_DIRECTORY_NAME, DIRECTORY]);
        assert_eq!(host.names(), [DISK_FILE_NAME, SAVE_COUNTER_FILE_NAME]);
        assert_eq!(host.drive().save_counter().unwrap(), 0);
    }
}

#[test]
fn discards_at_the_same_time_all_pass() {
    let host = Host::with_drive();
    std::thread::scope(|scope| {
        let discards: Vec<_> = (0..8).map(|_| scope.spawn(|| host.discard(&[]))).collect();
        for discard in discards {
            discard.join().unwrap().unwrap();
        }
    });
    assert_eq!(names_in(&host.root), LEFT);
    assert_eq!(names_in(&host.kept()), [LOCK_FILE_NAME]);
}
