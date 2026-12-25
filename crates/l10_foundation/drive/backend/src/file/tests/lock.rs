use std::cell::Cell;
use std::fs::TryLockError;
use std::io;
use std::sync::{Barrier, mpsc};
use std::time::{Duration, Instant};

use super::*;
use crate::file::lock::{BEFORE_LOCK_WAITS, LOCK_ATTEMPTS, in_attempts};

/// How long after the event that ends its wait a call of `lock_until` can
/// take to be back: after the lock it waits for is let go, or after its
/// deadline. It is wide for a slow host. A wait of a second or more between
/// two requests, or a deadline that is read as seconds later than it is,
/// goes over it.
const LATE_BOUND: Duration = Duration::from_secs(1);

fn kept_directories(host: &Host) -> PathBuf {
    host.root.join(KEPT_DIRECTORY_NAME)
}

fn lock_file(host: &Host) -> PathBuf {
    host.kept().join(LOCK_FILE_NAME)
}

/// Asks, with a descriptor of the test's own and with no wait, whether the
/// drive's lock is held.
fn is_held(host: &Host) -> bool {
    is_locked(&File::open(lock_file(host)).unwrap())
}

/// Asks with no wait whether a descriptor other than `file` holds a lock on
/// the file of `file`.
fn is_locked(file: &File) -> bool {
    match file.try_lock() {
        Ok(()) => {
            file.unlock().unwrap();
            false
        }
        Err(TryLockError::WouldBlock) => true,
        Err(TryLockError::Error(error)) => panic!("{error}"),
    }
}

fn is_other_lock(error: &DriveError) -> bool {
    matches!(error, DriveError::Io(error) if error.kind() == io::ErrorKind::InvalidInput)
}

fn is_timed_out(error: &DriveError) -> bool {
    matches!(error, DriveError::Io(error) if error.kind() == io::ErrorKind::TimedOut)
}

/// `lock_until` with a deadline that only a lock which is never free
/// reaches.
fn lock_until_far(drive: &FileDrive) -> Result<DriveLock, DriveError> {
    drive.lock_until(Instant::now() + START_BOUND)
}

#[test]
fn lock_makes_a_private_place_outside_the_drives_directory_and_no_drive() {
    let host = Host::bare();
    let lock = host.lock();
    assert_eq!(names_in(&host.root), [KEPT_DIRECTORY_NAME]);
    assert_eq!(names_in(&kept_directories(&host)), [DIRECTORY]);
    assert_eq!(names_in(&host.kept()), [LOCK_FILE_NAME]);
    for directory in [kept_directories(&host), host.kept()] {
        let metadata = fs::symlink_metadata(&directory).unwrap();
        assert!(metadata.is_dir());
        assert_eq!(metadata.mode() & 0o777, 0o700, "{directory:?}");
    }
    let file = fs::symlink_metadata(lock_file(&host)).unwrap();
    assert!(file.is_file());
    assert_eq!(
        (file.mode() & 0o7777, file.nlink(), file.len()),
        (0o600, 1, 0)
    );

    // What the lock gives the caller is the drive's kept directory.
    assert_eq!(lock.kept_path(), host.kept());
    let given = lock.kept().metadata().unwrap();
    let there = fs::symlink_metadata(host.kept()).unwrap();
    assert_eq!((given.dev(), given.ino()), (there.dev(), there.ino()));
}

/// What a `lock` that stopped part of the way leaves, the next one
/// finishes.
#[test]
fn lock_finishes_a_place_that_is_there_in_part() {
    for part in [
        KEPT_DIRECTORY_NAME,
        &format!("{KEPT_DIRECTORY_NAME}/{DIRECTORY}"),
    ] {
        let host = Host::bare();
        fs::create_dir_all(host.root.join(part)).unwrap();
        drop(host.lock());
        assert_eq!(names_in(&host.root), [KEPT_DIRECTORY_NAME], "{part}");
        assert_eq!(names_in(&host.kept()), [LOCK_FILE_NAME], "{part}");
    }
}

/// Each name on the way to the lock file is durable when `lock` returns.
/// A `lock` that made a name and stopped before its sync leaves that sync
/// to the next one, which finds the name: so each `lock` syncs the drive's
/// kept directory, the directory of the kept directories and the root.
#[test]
fn lock_syncs_its_place_and_the_root_when_it_makes_the_place_and_when_it_finds_it() {
    let host = Host::bare();
    for case in ["makes the place", "finds the place"] {
        let synced = synced_by(|| drop(host.lock()));
        let want = [
            id_of(&host.kept()),
            id_of(&kept_directories(&host)),
            id_of(&host.root),
        ];
        assert_eq!(synced, want, "{case}");
    }
}

#[test]
fn a_lock_of_a_drive_that_has_its_place_changes_nothing() {
    let retired = Host::with_drive();
    retired.retire(&[]).unwrap();
    for host in [Host::empty(), Host::with_drive(), retired] {
        let before = host.listing();
        drop(host.lock());
        assert_eq!(host.listing(), before);
    }
}

#[test]
fn lock_needs_the_root_and_makes_nothing() {
    let host = Host::bare();
    fs::remove_dir(&host.root).unwrap();
    let before = host.listing();
    let error = host.drive().lock().unwrap_err();
    assert!(is_missing(&error), "{error:?}");
    assert_eq!(host.listing(), before);
}

/// `lock` on a root with one thing wrong on the way to the lock file: the
/// answer is `Unsafe`, and nothing on the host changed.
fn assert_lock_refuses(case: &str, wrong: impl FnOnce(&mut Host)) {
    let mut host = Host::bare();
    wrong(&mut host);
    let before = host.listing();
    let error = host.drive().lock().unwrap_err();
    assert!(is_unsafe(&error), "{case}: {error:?}");
    assert_eq!(host.listing(), before, "{case}: the host changed");
}

/// A link must not send the kept directory or the lock file out of the
/// root.
#[test]
fn lock_refuses_a_symbolic_link_on_the_way() {
    assert_lock_refuses("root", Host::link_root);
    assert_lock_refuses("kept directories, to a directory", |host| {
        fs::create_dir(host.outside("kept")).unwrap();
        symlink(host.outside("kept"), kept_directories(host)).unwrap();
    });
    assert_lock_refuses("kept directories, to nothing", |host| {
        symlink(host.outside("absent"), kept_directories(host)).unwrap();
    });
    assert_lock_refuses("kept directory, to a directory", |host| {
        fs::create_dir(kept_directories(host)).unwrap();
        fs::create_dir(host.outside("kept")).unwrap();
        symlink(host.outside("kept"), host.kept()).unwrap();
    });
    assert_lock_refuses("kept directory, to nothing", |host| {
        fs::create_dir(kept_directories(host)).unwrap();
        symlink(host.outside("absent"), host.kept()).unwrap();
    });
    assert_lock_refuses("lock file, to a file", |host| {
        fs::create_dir_all(host.kept()).unwrap();
        fs::write(host.outside("lock"), "").unwrap();
        symlink(host.outside("lock"), lock_file(host)).unwrap();
    });
    assert_lock_refuses("lock file, to nothing", |host| {
        fs::create_dir_all(host.kept()).unwrap();
        symlink(host.outside("absent"), lock_file(host)).unwrap();
    });
}

#[test]
fn lock_refuses_what_is_not_a_directory_or_one_regular_file() {
    assert_lock_refuses("a file at the kept directories", |host| {
        fs::write(kept_directories(host), "").unwrap();
    });
    assert_lock_refuses("a file at the kept directory", |host| {
        fs::create_dir(kept_directories(host)).unwrap();
        fs::write(host.kept(), "").unwrap();
    });
    assert_lock_refuses("a directory at the lock file", |host| {
        fs::create_dir_all(lock_file(host)).unwrap();
    });
    // An open that waits for a writer of the pipe would wait for ever.
    assert_lock_refuses("a pipe at the lock file", |host| {
        fs::create_dir_all(host.kept()).unwrap();
        nix::unistd::mkfifo(lock_file(host).as_path(), Mode::S_IRUSR | Mode::S_IWUSR).unwrap();
    });
    // The open itself refuses a socket.
    assert_lock_refuses("a socket at the lock file", |host| {
        fs::create_dir_all(host.kept()).unwrap();
        drop(UnixListener::bind(lock_file(host)).unwrap());
    });
    assert_lock_refuses("a lock file with a second name", |host| {
        fs::create_dir_all(host.kept()).unwrap();
        fs::write(lock_file(host), "").unwrap();
        fs::hard_link(lock_file(host), host.outside("second")).unwrap();
    });
}

#[test]
fn a_lock_is_held_until_it_is_dropped_and_holds_one_drive_only() {
    let host = Host::empty();
    assert!(!is_held(&host));
    let lock = host.lock();
    assert!(is_held(&host));
    // The lock of another drive does not wait for this one.
    let other = FileDrive::new(&host.root, "drive-b", false).unwrap();
    drop(other.lock().unwrap());
    assert!(is_held(&host));
    drop(lock);
    assert!(!is_held(&host));
}

/// Holds the drive's lock, starts a second lock with `take` and, once
/// that one has opened the kept directory and the lock file and waits,
/// runs `change` and lets the first go. Gives the answer of the lock that
/// waited, and a descriptor of the lock file of before the change. The
/// second lock is taken on another thread and comes back over a channel:
/// a held lock can go to another thread.
///
/// The second lock says that the two are open from inside `lock`, at the
/// step that only a test build has, right before it asks for the lock. So
/// it holds what was at the two paths before `change`, whenever its
/// thread runs: only its look after the wait can tell what `change` did.
fn answer_of_a_call_that_waited_through(
    host: &Host,
    take: impl FnOnce(&FileDrive) -> Result<DriveLock, DriveError> + Send,
    change: impl FnOnce(),
) -> (Result<DriveLock, DriveError>, File) {
    let first = host.lock();
    let before = File::open(lock_file(host)).unwrap();
    let (opened, opens) = mpsc::channel();
    let (taken, wait) = mpsc::channel();
    std::thread::scope(|scope| {
        scope.spawn(|| {
            BEFORE_LOCK_WAITS.set(Some(Box::new(move || opened.send(()).unwrap())));
            taken.send(take(&host.drive())).unwrap();
        });
        if opens.recv_timeout(START_BOUND).is_err() {
            // The second lock waits for the first, and the scope waits for
            // the second: the first goes before the test fails.
            drop(first);
            panic!("the second lock did not say that its files are open");
        }
        // A lock that does not wait is here long before this.
        // This is evidence from time, not proof that the second lock
        // waited: a thread that is slow between the step and its request
        // for the lock is as silent. It can pass with a lock that does not
        // wait; it cannot fail with one that waits. Only the test of the
        // wait itself leans on it. The tests of a changed host do not: by
        // the step, the second lock has its two descriptors from before
        // `change`, and what they assert of its answer holds whether its
        // request waited or came late. That a held lock keeps another
        // descriptor out is asserted with no wait, with `is_held`.
        let early = wait.recv_timeout(Duration::from_millis(300));
        assert!(
            matches!(early, Err(mpsc::RecvTimeoutError::Timeout)),
            "the second lock did not wait"
        );
        change();
        drop(first);
        (wait.recv().unwrap(), before)
    })
}

fn answer_of_a_lock_that_waited_through(
    host: &Host,
    change: impl FnOnce(),
) -> (Result<DriveLock, DriveError>, File) {
    answer_of_a_call_that_waited_through(host, FileDrive::lock, change)
}

fn lock_that_waited_through(host: &Host, change: impl FnOnce()) -> (DriveLock, File) {
    let (answer, before) = answer_of_a_lock_that_waited_through(host, change);
    (answer.unwrap(), before)
}

#[test]
fn a_second_lock_of_a_drive_waits_for_the_first() {
    let host = Host::empty();
    let (second, _) = lock_that_waited_through(&host, || {});
    assert!(is_held(&host));
    drop(second);
    assert!(!is_held(&host));
}

/// `lock` is a lock on the lock file that is at the drive's path now, in
/// the kept directory that is at its path now: the next call locks the
/// file at the path, and waits for no other.
fn assert_lock_is_at_the_path(host: &Host, lock: &DriveLock) {
    let id = |metadata: fs::Metadata| (metadata.dev(), metadata.ino());
    assert_eq!(
        lock.kept().metadata().ok().map(id),
        fs::metadata(host.kept()).ok().map(id),
        "the lock is in a kept directory that is not the one at the path"
    );
    assert!(
        lock_file(host).exists() && is_held(host),
        "the lock file at the path is not held"
    );
}

/// The host renames the kept directory away while a lock waits for the
/// file in it. The lock that waited is taken again, at the path.
#[test]
fn a_lock_that_waited_is_at_the_path_when_the_kept_directory_was_renamed_away() {
    let host = Host::empty();
    let moved = host.outside("moved-kept");
    let (second, before) =
        lock_that_waited_through(&host, || fs::rename(host.kept(), &moved).unwrap());
    assert_lock_is_at_the_path(&host, &second);
    assert!(!is_locked(&before), "the lock file that went away is held");
    assert_eq!(names_in(&moved), [LOCK_FILE_NAME]);
}

/// The host puts a new kept directory at the path while a lock waits, and
/// moves the lock file into it. The lock that waited is on the file at
/// the path; the directory that it gives must be the one at the path too.
#[test]
fn a_lock_that_waited_is_at_the_path_when_the_lock_file_went_to_a_new_kept_directory() {
    let host = Host::empty();
    let moved = host.outside("moved-kept");
    let (second, before) = lock_that_waited_through(&host, || {
        fs::rename(host.kept(), &moved).unwrap();
        fs::create_dir(host.kept()).unwrap();
        fs::rename(moved.join(LOCK_FILE_NAME), lock_file(&host)).unwrap();
    });
    assert_lock_is_at_the_path(&host, &second);
    assert!(is_locked(&before), "the lock file was made again");
}

/// The host removes the lock file while a lock waits for it. The lock that
/// waited is taken again, on the file that the call makes at the path.
#[test]
fn a_lock_that_waited_is_at_the_path_when_the_lock_file_was_removed() {
    let host = Host::empty();
    let (second, before) =
        lock_that_waited_through(&host, || fs::remove_file(lock_file(&host)).unwrap());
    assert_lock_is_at_the_path(&host, &second);
    assert!(!is_locked(&before), "the lock file that went away is held");
}

/// The host puts a symbolic link to the kept directory at its path while a
/// lock waits. No lock is given through the link: the call starts again
/// and refuses the link, as every call does.
#[test]
fn a_lock_that_waited_is_not_given_through_a_link_at_the_path_of_the_kept_directory() {
    let host = Host::empty();
    let moved = host.outside("moved-kept");
    let (answer, before) = answer_of_a_lock_that_waited_through(&host, || {
        fs::rename(host.kept(), &moved).unwrap();
        symlink(&moved, host.kept()).unwrap();
    });
    let Err(error) = answer else {
        panic!("a lock was given through the link");
    };
    assert!(is_unsafe(&error), "{error:?}");
    assert!(!is_locked(&before), "the lock file behind the link is held");
}

/// `lock` starts again a fixed number of times and then fails with an
/// error of its own. An attempt that fails ends it at once.
#[test]
fn lock_gives_up_after_a_fixed_count_of_attempts_with_an_error_of_its_own() {
    let mut attempts = 0;
    let never: Result<(), _> = in_attempts(|| {
        attempts += 1;
        Ok(None)
    });
    assert!(matches!(never, Err(DriveError::LockMoved)), "{never:?}");
    assert_eq!(attempts, LOCK_ATTEMPTS);

    let mut attempts = 0;
    let last = in_attempts(|| {
        attempts += 1;
        Ok((attempts == LOCK_ATTEMPTS).then_some(attempts))
    });
    assert_eq!(last.unwrap(), LOCK_ATTEMPTS);

    let mut attempts = 0;
    let failed: Result<(), _> = in_attempts(|| {
        attempts += 1;
        Err(DriveError::Missing)
    });
    assert!(matches!(failed, Err(DriveError::Missing)), "{failed:?}");
    assert_eq!(attempts, 1);
}

/// Holds the drive's lock and asks for it on another thread with
/// `lock_until`, with a deadline `wait` after the request. Runs `then`
/// with the answer and the time the call took, while the first lock is
/// held still.
fn with_a_lock_until_that_met_a_held_lock(
    host: &Host,
    wait: Duration,
    then: impl FnOnce(Result<DriveLock, DriveError>, Duration),
) {
    with_a_lock_until_that_met(host, host.lock(), wait, then);
}

/// As `with_a_lock_until_that_met_a_held_lock`, with the lock `first`
/// as the one that is held.
fn with_a_lock_until_that_met(
    host: &Host,
    first: DriveLock,
    wait: Duration,
    then: impl FnOnce(Result<DriveLock, DriveError>, Duration),
) {
    let (answered, answers) = mpsc::channel();
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let start = Instant::now();
            let answer = host.drive().lock_until(start + wait);
            answered.send((answer, start.elapsed())).unwrap();
        });
        let Ok((answer, took)) = answers.recv_timeout(wait + START_BOUND) else {
            // The call waits for the first lock, and the scope waits for
            // the call: the first goes before the test fails.
            drop(first);
            panic!("lock_until was not back {START_BOUND:?} after its deadline");
        };
        then(answer, took);
        drop(first);
    });
}

/// The wait of `lock_until` has an end, the deadline, and the call is not
/// back before it: a caller with 30 seconds gets all of them. Nor is it
/// back long after it.
#[test]
fn lock_until_gives_up_at_its_deadline_and_not_before_while_another_holds_the_lock() {
    let host = Host::empty();
    let before = host.listing();
    let wait = Duration::from_millis(300);
    with_a_lock_until_that_met_a_held_lock(&host, wait, |answer, took| {
        let error = answer.expect_err("a lock was given while another held it");
        assert!(is_timed_out(&error), "{error:?}");
        assert!(took >= wait, "gave up after {took:?}, before its deadline");
        assert!(
            took <= wait + LATE_BOUND,
            "gave up after {took:?}, long after its deadline"
        );
        assert!(is_held(&host), "the first lock was let go");
    });
    assert!(!is_held(&host), "the call that gave up holds the lock");
    assert_eq!(host.listing(), before, "the host changed");
}

/// A deadline that is past at the call leaves one request: a free lock is
/// taken, and a held one is not waited for.
#[test]
fn lock_until_asks_once_when_its_deadline_is_past() {
    let host = Host::empty();
    let past = Instant::now();
    let lock = host
        .drive()
        .lock_until(past)
        .expect("a free lock was not taken");
    assert!(is_held(&host));
    drop(lock);
    assert!(!is_held(&host));

    with_a_lock_until_that_met_a_held_lock(&host, Duration::ZERO, |answer, _| {
        let error = answer.expect_err("a lock was given while another held it");
        assert!(is_timed_out(&error), "{error:?}");
    });
}

/// A lock that is let go before the deadline is taken: the call asks
/// again while it waits.
#[test]
fn lock_until_waits_for_the_first_lock_and_takes_it_when_it_is_let_go_in_time() {
    let host = Host::empty();
    let (answer, _) = answer_of_a_call_that_waited_through(&host, lock_until_far, || {});
    let second = answer.expect("the lock that was let go was not taken");
    assert!(is_held(&host));
    drop(second);
    assert!(!is_held(&host));
}

/// A lock that is let go long before the deadline is taken soon after,
/// and not at the deadline: the call asks again every short while. So a
/// caller with 30 seconds does not wait them out behind a holder that was
/// done at once. The bound, `LATE_BOUND`, is wide for a slow host and far
/// under the deadline.
#[test]
fn lock_until_takes_a_lock_that_is_let_go_soon_and_not_at_its_deadline() {
    let host = Host::empty();
    let let_go = Cell::new(None);
    let (answer, _) = answer_of_a_call_that_waited_through(&host, lock_until_far, || {
        let_go.set(Some(Instant::now()));
    });
    let after = let_go
        .get()
        .expect("the first lock was not let go")
        .elapsed();
    answer.expect("the lock that was let go was not taken");
    assert!(
        after < LATE_BOUND,
        "taken {after:?} after the first lock was let go"
    );
}

/// The last request comes at the deadline or after it: a lock that is let
/// go before the deadline is taken, also when that is after the request
/// before the last one.
///
/// In a round, the first lock is held, a second call waits for it, and the
/// first is dropped a few milliseconds before the deadline of the second.
/// The round is valid when the drop was over before the deadline, and then
/// the second call must have the lock. A round in which this thread was too
/// late says nothing. The deadline moves by a millisecond from round to
/// round, so the requests of the second call do not stay in one place
/// before it.
#[test]
fn lock_until_takes_a_lock_that_is_let_go_just_before_its_deadline() {
    const VALID_ROUNDS: usize = 20;
    const MOST_ROUNDS: u64 = 400;

    let host = Host::empty();
    let mut valid = 0;
    for round in 0..MOST_ROUNDS {
        let first = host.lock();
        let wait = Duration::from_millis(50 + round % 10);
        let (opened, opens) = mpsc::channel();
        let (answer, deadline, let_go_in_time) = std::thread::scope(|scope| {
            let (told, deadlines) = mpsc::channel();
            let host = &host;
            let second = scope.spawn(move || {
                BEFORE_LOCK_WAITS.set(Some(Box::new(move || opened.send(()).unwrap())));
                let drive = host.drive();
                let deadline = Instant::now() + wait;
                told.send(deadline).unwrap();
                drive.lock_until(deadline)
            });
            let deadline: Instant = deadlines.recv().unwrap();
            if opens.recv_timeout(START_BOUND).is_err() {
                drop(first);
                panic!("the second call did not say that its files are open");
            }
            let let_go_at = deadline - Duration::from_millis(3);
            let sleep_until = let_go_at - Duration::from_millis(2);
            std::thread::sleep(sleep_until.saturating_duration_since(Instant::now()));
            while Instant::now() < let_go_at {
                std::hint::spin_loop();
            }
            drop(first);
            let let_go_in_time = Instant::now() < deadline;
            (second.join().unwrap(), deadline, let_go_in_time)
        });
        if let_go_in_time {
            if let Err(error) = answer {
                panic!(
                    "round {round}, after {valid} valid rounds that passed: the lock was let \
                     go before the deadline {deadline:?} and the call did not take it: {error:?}"
                );
            }
            valid += 1;
            if valid == VALID_ROUNDS {
                return;
            }
        }
    }
    panic!("only {valid} valid rounds of {VALID_ROUNDS} in {MOST_ROUNDS} rounds");
}

/// An error of the request that does not say "held" is given back at once,
/// as itself: it is not waited through as if another held the lock. A file
/// that was opened only as a path takes no lock, and the request for one
/// fails with `EBADF`.
#[cfg(target_os = "linux")]
#[test]
fn lock_before_gives_back_at_once_an_error_of_the_request_that_is_not_held() {
    use std::os::unix::fs::OpenOptionsExt as _;

    use crate::file::lock::lock_before;

    let host = Host::empty();
    let path_only = OpenOptions::new()
        .read(true)
        .custom_flags(nix::fcntl::OFlag::O_PATH.bits())
        .open(lock_file(&host))
        .unwrap();
    let start = Instant::now();
    let answer = lock_before(&path_only, start + Duration::from_secs(2));
    let took = start.elapsed();
    let error = answer.expect_err("a lock on a file that was opened only as a path");
    let DriveError::Io(cause) = &error else {
        panic!("{error:?}");
    };
    assert_eq!(
        cause.raw_os_error(),
        Some(nix::errno::Errno::EBADF as i32),
        "{error:?}"
    );
    assert!(took < LATE_BOUND, "the error was given after {took:?}");
}

/// The lock that `lock_until` gives keeps a second `lock_until` out, as
/// the lock of `lock` does: the second call gives up at its deadline, with
/// the text of that error, and the lock is free for it once the first is
/// dropped.
#[test]
fn a_lock_from_lock_until_keeps_a_second_lock_until_out() {
    let host = Host::empty();
    let first = lock_until_far(&host.drive()).expect("a free lock was not taken");
    with_a_lock_until_that_met(&host, first, Duration::from_millis(50), |answer, _| {
        let error = answer.expect_err("two calls of lock_until hold the lock at one time");
        assert!(is_timed_out(&error), "{error:?}");
        let DriveError::Io(cause) = &error else {
            panic!("{error:?}");
        };
        assert_eq!(
            cause.to_string(),
            "another held the drive's lock at the deadline"
        );
        assert!(is_held(&host), "the first lock was let go");
    });
    assert!(!is_held(&host), "the call that gave up holds the lock");
    let second = lock_until_far(&host.drive()).expect("the lock that was let go was not taken");
    assert!(is_held(&host));
    drop(second);
    assert!(!is_held(&host));
}

/// Two calls of `lock_until` that ask at one time for a free lock: one
/// gets it and the other gives up at its deadline. The test holds the lock
/// that was given until the other call has its answer, so no sleep of the
/// test decides the count, and a call that never gives up fails the test
/// and does not stop it.
#[test]
fn two_calls_of_lock_until_at_one_time_get_one_lock() {
    for round in 0..10 {
        let host = Host::empty();
        let start = Barrier::new(2);
        let (answered, answers) = mpsc::channel();
        let (given, gave_up) = std::thread::scope(|scope| {
            for _ in 0..2 {
                let answered = answered.clone();
                let (host, start) = (&host, &start);
                scope.spawn(move || {
                    let drive = host.drive();
                    start.wait();
                    let deadline = Instant::now() + Duration::from_millis(50);
                    answered.send(drive.lock_until(deadline)).unwrap();
                });
            }
            // The answers stay here, and a lock among them stays held,
            // until the two calls are back.
            let mut held = Vec::new();
            while held.len() < 2 {
                let Ok(answer) = answers.recv_timeout(START_BOUND) else {
                    break;
                };
                held.push(answer);
            }
            let given = held.iter().filter(|answer| answer.is_ok()).count();
            let gave_up = held
                .iter()
                .filter(|answer| matches!(answer, Err(error) if is_timed_out(error)))
                .count();
            (given, gave_up)
        });
        assert_eq!(
            (given, gave_up),
            (1, 1),
            "round {round}: locks given and calls that gave up"
        );
        assert!(!is_held(&host), "round {round}: a lock is held still");
    }
}

/// What `lock_until` makes and gives is what `lock` makes and gives: the
/// place of the lock, and a lock that `create` takes as the drive's.
#[test]
fn lock_until_makes_the_place_that_lock_makes_and_gives_the_drives_lock() {
    let host = Host::bare();
    let mut lock = lock_until_far(&host.drive()).expect("no lock on a root with no drive");
    assert_eq!(names_in(&host.root), [KEPT_DIRECTORY_NAME]);
    assert_eq!(names_in(&kept_directories(&host)), [DIRECTORY]);
    assert_eq!(names_in(&host.kept()), [LOCK_FILE_NAME]);
    assert_eq!(lock.kept_path(), host.kept());
    assert!(is_held(&host));

    let made = host.drive().create(&mut lock, size());
    assert!(made.is_ok(), "create refused this lock: {made:?}");
    drop(lock);
    assert!(!is_held(&host));
}

/// The failures of `lock` are those of `lock_until`, with nothing made.
#[test]
fn lock_until_fails_as_lock_does_and_makes_nothing() {
    let host = Host::bare();
    fs::remove_dir(&host.root).unwrap();
    let before = host.listing();
    let error = lock_until_far(&host.drive()).expect_err("a lock with no root");
    assert!(is_missing(&error), "{error:?}");
    assert_eq!(host.listing(), before);

    let mut host = Host::bare();
    host.link_root();
    let before = host.listing();
    let error = lock_until_far(&host.drive()).expect_err("a lock through a link at the root");
    assert!(is_unsafe(&error), "{error:?}");
    assert_eq!(host.listing(), before, "the host changed");
}

/// The look after the wait is the same with a deadline: the host removes
/// the lock file while the call waits, and the lock it gives is on the
/// file that the call makes at the path.
#[test]
fn a_lock_until_that_waited_is_at_the_path_when_the_lock_file_was_removed() {
    let host = Host::empty();
    let (answer, before) = answer_of_a_call_that_waited_through(&host, lock_until_far, || {
        fs::remove_file(lock_file(&host)).unwrap()
    });
    let second = answer.expect("no lock was given at the path");
    assert_lock_is_at_the_path(&host, &second);
    assert!(!is_locked(&before), "the lock file that went away is held");
}

/// No lock is given through a link that the host put at the path of the
/// kept directory while the call waited.
#[test]
fn a_lock_until_that_waited_is_not_given_through_a_link_at_the_path_of_the_kept_directory() {
    let host = Host::empty();
    let moved = host.outside("moved-kept");
    let (answer, before) = answer_of_a_call_that_waited_through(&host, lock_until_far, || {
        fs::rename(host.kept(), &moved).unwrap();
        symlink(&moved, host.kept()).unwrap();
    });
    let Err(error) = answer else {
        panic!("a lock was given through the link");
    };
    assert!(is_unsafe(&error), "{error:?}");
    assert!(!is_locked(&before), "the lock file behind the link is held");
}

/// The flags of each descriptor that this process has open on `file`.
#[cfg(target_os = "linux")]
fn flags_of_descriptors_on(file: &fs::Metadata) -> Vec<i32> {
    fs::read_dir("/proc/self/fd")
        .unwrap()
        .filter_map(|entry| {
            let entry = entry.ok()?;
            let open = fs::metadata(entry.path()).ok()?;
            ((open.dev(), open.ino()) == (file.dev(), file.ino())).then(|| entry.file_name())
        })
        .map(|number| {
            let info = Path::new("/proc/self/fdinfo").join(number);
            let info = fs::read_to_string(info).unwrap();
            let flags = info.lines().find_map(|line| line.strip_prefix("flags:"));
            i32::from_str_radix(flags.unwrap().trim(), 8).unwrap()
        })
        .collect()
}

/// A program that the process starts must not get the descriptor: the lock
/// would then be held after the drop, for as long as that program runs.
#[cfg(target_os = "linux")]
#[test]
fn a_held_lock_is_one_descriptor_that_a_started_program_does_not_get() {
    let host = Host::empty();
    let file = fs::metadata(lock_file(&host)).unwrap();
    assert_eq!(flags_of_descriptors_on(&file), [0; 0]);
    let lock = host.lock();
    let flags = flags_of_descriptors_on(&file);
    assert_eq!(flags.len(), 1, "{flags:?}");
    assert_ne!(flags[0] & nix::fcntl::OFlag::O_CLOEXEC.bits(), 0);
    drop(lock);
    assert_eq!(flags_of_descriptors_on(&file), [0; 0]);
}

/// A call that gave up has closed the lock file: nothing of it is left
/// that could hold the lock later.
#[cfg(target_os = "linux")]
#[test]
fn a_lock_until_that_gave_up_keeps_no_descriptor_of_the_lock_file() {
    let host = Host::empty();
    let file = fs::metadata(lock_file(&host)).unwrap();
    with_a_lock_until_that_met_a_held_lock(&host, Duration::from_millis(50), |answer, _| {
        let error = answer.expect_err("a lock was given while another held it");
        assert!(is_timed_out(&error), "{error:?}");
        let flags = flags_of_descriptors_on(&file);
        assert_eq!(
            flags.len(),
            1,
            "descriptors beside the first lock's: {flags:?}"
        );
    });
    assert_eq!(flags_of_descriptors_on(&file), [0; 0]);
}

/// A caller that must not wait on its own thread takes the lock on another
/// one and moves it out: the lock borrows nothing from the drive's handle.
#[test]
fn a_lock_taken_on_another_thread_is_held_by_the_one_it_moves_to() {
    let host = Host::empty();
    let drive = host.drive();
    let lock = std::thread::spawn(move || drive.lock().unwrap())
        .join()
        .unwrap();
    assert!(is_held(&host));
    drop(lock);
    assert!(!is_held(&host));
}

#[test]
fn new_refuses_the_name_of_the_kept_directories() {
    let host = Host::bare();
    let error = FileDrive::new(&host.root, KEPT_DIRECTORY_NAME, false).unwrap_err();
    assert!(is_unsafe(&error), "{error:?}");
}

/// A lock that is not the drive's own serializes nothing for it.
#[test]
fn create_raise_retire_and_discard_refuse_the_lock_of_another_drive_and_change_nothing() {
    for host in [Host::empty(), Host::with_drive()] {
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
            let error = host.drive().create(lock, size()).unwrap_err();
            assert!(is_other_lock(&error), "{case}, create: {error:?}");
            let error = host.drive().raise_save_counter(lock).unwrap_err();
            assert!(is_other_lock(&error), "{case}, raise: {error:?}");
            let error = host.drive().retire(lock, &[]).unwrap_err();
            assert!(is_other_lock(&error), "{case}, retire: {error:?}");
            let error = host.drive().discard(lock, &[]).unwrap_err();
            assert!(is_other_lock(&error), "{case}, discard: {error:?}");
        }
        assert_eq!(host.listing(), before);
    }
}

/// Takes the drive's lock, puts the root aside and makes a new root at
/// the root's path. The lock that it gives was taken in the old root.
fn lock_of_a_root_put_aside(host: &Host) -> DriveLock {
    let lock = host.lock();
    fs::rename(&host.root, host.outside("aside")).unwrap();
    fs::create_dir(&host.root).unwrap();
    lock
}

/// The lock holds the drive of the root it was taken in, and not the
/// drive that has the same name in the root at that path now.
#[test]
fn retire_refuses_the_lock_of_a_root_put_aside_and_keeps_the_drive_of_the_new_root() {
    let host = Host::with_drive();
    let mut stale = lock_of_a_root_put_aside(&host);
    host.create(size()).unwrap();
    let before = host.listing();

    let error = host.drive().retire(&mut stale, &[]).unwrap_err();
    assert!(is_other_lock(&error), "{error:?}");
    assert_eq!(host.listing(), before, "the host changed");
}

/// The new root has no kept directory for the drive: nothing is at the
/// path of the lock.
#[test]
fn create_refuses_the_lock_of_a_root_put_aside_and_makes_nothing_in_the_new_root() {
    let host = Host::empty();
    let mut stale = lock_of_a_root_put_aside(&host);
    let before = host.listing();

    let error = host.drive().create(&mut stale, size()).unwrap_err();
    assert!(is_other_lock(&error), "{error:?}");
    assert!(!host.file().exists(), "a file was made in the new root");
    assert_eq!(host.listing(), before, "the host changed");
}

/// The same lock through `discard`. The drive of the new root ran no
/// guest, so the lock is all that keeps it.
#[test]
fn discard_refuses_the_lock_of_a_root_put_aside_and_keeps_the_drive_of_the_new_root() {
    let host = Host::empty();
    let mut stale = lock_of_a_root_put_aside(&host);
    host.create(size()).unwrap();
    let before = host.listing();

    let error = host.drive().discard(&mut stale, &[]).unwrap_err();
    assert!(is_other_lock(&error), "{error:?}");
    assert_eq!(host.listing(), before, "the host changed");
}

/// The kept directory was moved out of the root and a link leads to it.
/// The lock is held in it still, and it is not under the root.
#[test]
fn discard_refuses_a_lock_whose_kept_directory_is_behind_a_link_and_keeps_the_drive() {
    let host = Host::with_drive();
    let mut lock = host.lock();
    fs::rename(host.kept(), host.outside("kept")).unwrap();
    symlink(host.outside("kept"), host.kept()).unwrap();
    let before = host.listing();

    let error = host.drive().discard(&mut lock, &[]).unwrap_err();
    assert!(is_unsafe(&error), "{error:?}");
    assert_eq!(host.listing(), before, "the host changed");
}
