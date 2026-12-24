use std::fs::TryLockError;
use std::io;
use std::sync::mpsc;
use std::time::Duration;

use super::*;

fn kept_directories(host: &Host) -> PathBuf {
    host.root.join(KEPT_DIRECTORY_NAME)
}

fn lock_file(host: &Host) -> PathBuf {
    host.kept().join(LOCK_FILE_NAME)
}

/// Asks, with a descriptor of the test's own and with no wait, whether the
/// drive's lock is held.
fn is_held(host: &Host) -> bool {
    match File::open(lock_file(host)).unwrap().try_lock() {
        Ok(()) => false,
        Err(TryLockError::WouldBlock) => true,
        Err(TryLockError::Error(error)) => panic!("{error}"),
    }
}

fn is_other_lock(error: &DriveError) -> bool {
    matches!(error, DriveError::Io(error) if error.kind() == io::ErrorKind::InvalidInput)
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
        let synced = directories_synced_by(|| drop(host.lock()));
        let want = [
            directory_id(&host.kept()),
            directory_id(&kept_directories(&host)),
            directory_id(&host.root),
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

/// The second lock is taken on another thread and comes back over a
/// channel: a held lock can go to another thread.
#[test]
fn a_second_lock_of_a_drive_waits_for_the_first() {
    let host = Host::empty();
    let first = host.lock();
    let (started, starts) = mpsc::channel();
    let (taken, wait) = mpsc::channel();
    std::thread::scope(|scope| {
        scope.spawn(|| {
            started.send(()).unwrap();
            taken.send(host.lock()).unwrap();
        });
        wait_for_starts(&starts, 1);
        // A lock that does not wait is here long before this.
        let early = wait.recv_timeout(Duration::from_millis(300));
        assert!(
            matches!(early, Err(mpsc::RecvTimeoutError::Timeout)),
            "the second lock did not wait"
        );
        drop(first);
        let second = wait.recv().unwrap();
        assert!(is_held(&host));
        drop(second);
        assert!(!is_held(&host));
    });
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
