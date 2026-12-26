use std::collections::BTreeSet;
use std::io;

use super::*;
use crate::file::counter::SAVE_COUNTER_TEMPORARY_NAME;

fn is_invalid_data(error: &DriveError) -> bool {
    matches!(error, DriveError::Io(error) if error.kind() == io::ErrorKind::InvalidData)
}

fn temporary(host: &Host) -> PathBuf {
    host.directory().join(SAVE_COUNTER_TEMPORARY_NAME)
}

/// A drive with one thing wrong about its counter: the read, the raise and
/// the check give the answer, and nothing on the host changed.
fn assert_counter_refuses(
    case: &str,
    wrong: impl FnOnce(&mut Host),
    want: impl Fn(&DriveError) -> bool,
) {
    let mut host = Host::with_drive();
    wrong(&mut host);
    let before = host.listing();
    let drive = host.drive();
    let error = drive.save_counter().unwrap_err();
    assert!(want(&error), "{case}, read: {error:?}");
    let error = host.raise().unwrap_err();
    assert!(want(&error), "{case}, raise: {error:?}");
    let error = drive.check_save_counter(0).unwrap_err();
    assert!(want(&error), "{case}, check: {error:?}");
    assert_eq!(host.listing(), before, "{case}: the host changed");
}

#[test]
fn create_starts_the_counter_at_zero() {
    let host = Host::empty();
    host.create(size()).unwrap();
    assert_eq!(host.drive().save_counter().unwrap(), 0);
    let counter = fs::symlink_metadata(host.counter()).unwrap();
    assert!(counter.is_file());
    assert_eq!((counter.mode() & 0o7777, counter.nlink()), (0o600, 1));
}

#[test]
fn create_gives_an_unfinished_drive_a_counter_and_keeps_one_that_is_there() {
    let host = Host::with_unfinished_drive();
    host.create(size()).unwrap();
    assert_eq!(host.drive().save_counter().unwrap(), 0);

    let host = Host::with_unfinished_drive();
    fs::write(host.counter(), "3\n").unwrap();
    host.create(size()).unwrap();
    assert_eq!(host.drive().save_counter().unwrap(), 3);

    let host = Host::with_drive();
    host.raise().unwrap();
    host.create(size()).unwrap();
    assert_eq!(host.drive().save_counter().unwrap(), 1);
}

/// What `create` leaves when it stops between two of its steps: no drive
/// that `prepare` gives, and the next `create` makes it whole.
fn assert_create_finishes(case: &str, stop: impl FnOnce(&Host)) {
    let host = Host::with_unfinished_drive();
    stop(&host);
    let mut drive = host.drive();
    assert!(drive.prepare().is_err(), "{case}");
    host.create(size()).unwrap();
    assert_eq!(drive.prepare().unwrap().size(), size(), "{case}");
    assert_eq!(drive.save_counter().unwrap(), 0, "{case}");
}

#[test]
fn a_create_that_stopped_gives_no_drive_until_it_is_finished() {
    assert_create_finishes("directory only", |host| {
        fs::remove_file(host.file()).unwrap();
    });
    assert_create_finishes("file of length zero", |_| {});
    assert_create_finishes("file of length zero and a counter", |host| {
        fs::write(host.counter(), "0\n").unwrap();
    });
}

/// A counter that is gone must not come back as zero: a snapshot that was
/// saved at zero would then fit a file that guests have run on since.
#[test]
fn create_makes_no_counter_for_a_file_that_has_a_size() {
    let host = Host::with_drive();
    fs::remove_file(host.counter()).unwrap();
    let before = host.listing();
    host.create(size()).unwrap();
    assert_eq!(host.listing(), before);
}

#[test]
fn create_refuses_an_unfinished_drive_with_a_bad_counter_and_gives_no_size() {
    let host = Host::with_unfinished_drive();
    fs::write(host.counter(), "three\n").unwrap();
    let before = host.listing();
    let error = host.create(size()).unwrap_err();
    assert!(is_invalid_data(&error), "{error:?}");
    assert_eq!(host.listing(), before);
}

#[test]
fn raise_adds_one_and_the_host_holds_the_new_number() {
    let host = Host::with_drive();
    let file_before = fs::read(host.file()).unwrap();
    assert_eq!(host.raise().unwrap(), 1);
    assert_eq!(fs::read(host.counter()).unwrap(), b"1\n");
    assert_eq!(host.drive().save_counter().unwrap(), 1);
    assert_eq!(host.raise().unwrap(), 2);
    assert_eq!(host.drive().save_counter().unwrap(), 2);
    assert_eq!(host.names(), [DISK_FILE_NAME, SAVE_COUNTER_FILE_NAME]);
    assert_eq!(fs::read(host.file()).unwrap(), file_before);
    let counter = fs::symlink_metadata(host.counter()).unwrap();
    assert_eq!((counter.mode() & 0o7777, counter.nlink()), (0o600, 1));
}

#[test]
fn check_passes_for_the_number_of_the_counter_only() {
    let host = Host::with_drive();
    let drive = host.drive();
    host.raise().unwrap();
    let before = host.listing();
    drive.check_save_counter(1).unwrap();
    for other in [0, 2, u64::MAX] {
        let error = drive.check_save_counter(other).unwrap_err();
        assert!(matches!(error, DriveError::Replaced), "{other}: {error:?}");
    }
    assert_eq!(drive.save_counter().unwrap(), 1);
    assert_eq!(host.listing(), before, "a read or a check changed the host");
}

#[test]
fn raises_at_the_same_time_are_all_counted() {
    const THREADS: u64 = 8;
    const RAISES: u64 = 25;
    let host = Host::with_drive();
    let raised: BTreeSet<u64> = std::thread::scope(|scope| {
        let threads: Vec<_> = (0..THREADS)
            .map(|_| {
                scope.spawn(|| {
                    (0..RAISES)
                        .map(|_| host.raise().unwrap())
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        threads
            .into_iter()
            .flat_map(|thread| thread.join().unwrap())
            .collect()
    });
    assert_eq!(raised, (1..=THREADS * RAISES).collect());
    assert_eq!(host.drive().save_counter().unwrap(), THREADS * RAISES);
    assert_eq!(host.names(), [DISK_FILE_NAME, SAVE_COUNTER_FILE_NAME]);
}

#[test]
fn an_absent_counter_is_not_zero() {
    assert_counter_refuses(
        "no counter",
        |host| fs::remove_file(host.counter()).unwrap(),
        is_missing,
    );
    assert_counter_refuses(
        "no directory",
        |host| fs::remove_dir_all(host.directory()).unwrap(),
        is_missing,
    );
}

#[test]
fn the_counter_refuses_a_symbolic_link_on_the_way() {
    assert_counter_refuses(
        "directory is a link",
        |host| host.link_directory(),
        is_unsafe,
    );
    assert_counter_refuses("root is a link", Host::link_root, is_unsafe);
    assert_counter_refuses(
        "counter is a link",
        |host| {
            fs::rename(host.counter(), host.outside("moved-counter")).unwrap();
            symlink(host.outside("moved-counter"), host.counter()).unwrap();
        },
        is_unsafe,
    );
}

#[test]
fn the_counter_refuses_what_is_not_a_regular_file_with_one_name() {
    assert_counter_refuses(
        "second name",
        |host| fs::hard_link(host.counter(), host.outside("second-counter")).unwrap(),
        is_unsafe,
    );
    assert_counter_refuses(
        "directory",
        |host| {
            fs::remove_file(host.counter()).unwrap();
            fs::create_dir(host.counter()).unwrap();
        },
        is_unsafe,
    );
    assert_counter_refuses(
        "fifo",
        |host| {
            fs::remove_file(host.counter()).unwrap();
            nix::unistd::mkfifo(host.counter().as_path(), Mode::S_IRUSR | Mode::S_IWUSR).unwrap();
        },
        is_unsafe,
    );
    assert_counter_refuses(
        "socket",
        |host| {
            fs::remove_file(host.counter()).unwrap();
            drop(UnixListener::bind(host.counter()).unwrap());
        },
        is_unsafe,
    );
}

#[test]
fn the_counter_refuses_what_is_not_a_number_as_it_is_written() {
    let wrong: [&[u8]; 12] = [
        b"",
        b"\n",
        b"1",
        b"1\n\n",
        b"01\n",
        b"+1\n",
        b"-1\n",
        b" 1\n",
        b"1 \n",
        b"0x1\n",
        b"18446744073709551616\n",
        b"\xff\n",
    ];
    for bytes in wrong {
        assert_counter_refuses(
            &format!("{:?}", String::from_utf8_lossy(bytes)),
            |host| fs::write(host.counter(), bytes).unwrap(),
            is_invalid_data,
        );
    }
}

/// The longest counter is 21 bytes. A file that holds it and one byte more
/// is not a counter: a read that stops at 21 bytes would take it for one.
#[test]
fn the_counter_refuses_a_file_one_byte_longer_than_the_longest_counter() {
    let longest = format!("{}\n", u64::MAX);
    assert_eq!(longest.len(), 21);
    assert_counter_refuses(
        "the longest counter and one byte more",
        |host| fs::write(host.counter(), format!("{longest}\n")).unwrap(),
        is_invalid_data,
    );
}

#[test]
fn raise_stops_at_the_last_number() {
    let host = Host::with_drive();
    fs::write(host.counter(), format!("{}\n", u64::MAX)).unwrap();
    let before = host.listing();
    let drive = host.drive();
    assert_eq!(drive.save_counter().unwrap(), u64::MAX);
    let error = host.raise().unwrap_err();
    assert!(matches!(error, DriveError::Io(_)), "{error:?}");
    assert_eq!(host.listing(), before);
}

#[test]
fn raise_takes_the_place_of_a_new_counter_that_was_left_unfinished() {
    let host = Host::with_drive();
    fs::write(temporary(&host), "77").unwrap();
    assert_eq!(host.raise().unwrap(), 1);
    assert_eq!(host.drive().save_counter().unwrap(), 1);
    assert_eq!(host.names(), [DISK_FILE_NAME, SAVE_COUNTER_FILE_NAME]);
}

#[test]
fn raise_keeps_the_counter_when_the_new_one_cannot_be_written() {
    let host = Host::with_drive();
    fs::create_dir(temporary(&host)).unwrap();
    let before = host.listing();
    let error = host.raise().unwrap_err();
    assert!(matches!(error, DriveError::Io(_)), "{error:?}");
    assert_eq!(host.listing(), before);
    assert_eq!(host.drive().save_counter().unwrap(), 0);
}
