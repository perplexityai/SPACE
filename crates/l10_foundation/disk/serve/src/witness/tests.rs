use std::fs::File;
use std::io::{self, Seek, Write};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};

use super::{WitnessVerdict, check_after, check_with, check_witness};

const LONG: Duration = Duration::from_secs(60);

/// A file whose length tells it apart from the others.
fn file_of(len: usize) -> File {
    let mut file = tempfile::tempfile().unwrap();
    file.write_all(&vec![1; len]).unwrap();
    file
}

fn length(file: &File) -> u64 {
    file.metadata().unwrap().len()
}

#[test]
fn files_that_sync_are_ok() {
    let (data, index) = (file_of(1), file_of(2));
    let verdict = check_witness(&data, Some(&index), LONG);
    assert!(matches!(verdict, WitnessVerdict::Ok), "{verdict:?}");
    let verdict = check_witness(&data, None, LONG);
    assert!(matches!(verdict, WitnessVerdict::Ok), "{verdict:?}");
}

/// A real `fdatasync` that fails, with no failing disk: the null device takes
/// no sync.
#[cfg(target_os = "linux")]
#[test]
fn a_sync_that_fails_on_either_file_is_failed() {
    let (file, no_sync) = (file_of(1), File::open("/dev/null").unwrap());
    for (data, index) in [(&no_sync, &file), (&file, &no_sync)] {
        let verdict = check_witness(data, Some(index), LONG);
        assert!(
            matches!(&verdict, WitnessVerdict::Failed(error)
                if error.kind() == io::ErrorKind::InvalidInput),
            "{verdict:?}"
        );
    }
}

#[test]
fn data_goes_first_and_the_first_error_ends_the_check() {
    let (data, index) = (file_of(1), file_of(2));
    for fail_at in [1, 2] {
        let (seen, synced) = mpsc::channel();
        let verdict = check_with(&data, Some(&index), LONG, move |file| {
            seen.send(length(file)).unwrap();
            if length(file) == fail_at {
                return Err(io::ErrorKind::StorageFull.into());
            }
            Ok(())
        });
        assert!(
            matches!(&verdict, WitnessVerdict::Failed(error)
                if error.kind() == io::ErrorKind::StorageFull),
            "{verdict:?}"
        );
        let synced: Vec<u64> = synced.iter().collect();
        assert_eq!(synced, [1, 2][..usize::try_from(fail_at).unwrap()]);
    }
}

/// An error is kept for an open file, so a second open of the same path would
/// not do.
#[test]
fn the_sync_is_on_the_open_file_of_the_caller() {
    let mut data = file_of(7);
    data.rewind().unwrap();
    data.seek(io::SeekFrom::Start(3)).unwrap();
    let verdict = check_with(&data, None, LONG, |mut file| {
        assert_eq!(file.stream_position()?, 3);
        file.seek(io::SeekFrom::Start(5))?;
        Ok(())
    });
    assert!(matches!(verdict, WitnessVerdict::Ok), "{verdict:?}");
    assert_eq!(data.stream_position().unwrap(), 5);
}

#[test]
fn a_sync_with_no_end_is_not_known_at_the_limit() {
    let (release, held) = mpsc::channel::<()>();
    let limit = Duration::from_millis(200);
    let since = Instant::now();
    let verdict = check_with(&file_of(1), None, limit, move |_| {
        let _ = held.recv();
        Ok(())
    });
    assert!(matches!(verdict, WitnessVerdict::NotKnown), "{verdict:?}");
    assert!(since.elapsed() >= limit);
    drop(release);
}

#[test]
fn one_limit_holds_for_both_files_together() {
    let (data, index) = (file_of(1), file_of(2));
    let verdict = check_with(&data, Some(&index), Duration::from_millis(500), |_| {
        thread::sleep(Duration::from_millis(300));
        Ok(())
    });
    assert!(matches!(verdict, WitnessVerdict::NotKnown), "{verdict:?}");
}

#[test]
fn a_check_that_panics_is_failed() {
    let verdict = check_with(&file_of(1), None, LONG, |_| panic!("the sync panics"));
    assert!(matches!(verdict, WitnessVerdict::Failed(_)), "{verdict:?}");
}

#[test]
fn a_check_that_panics_before_its_first_sync_could_not_run() {
    let panics = || panic!("before the first sync");
    let verdict = check_after(&file_of(1), None, LONG, panics, |_| Ok(()));
    assert!(
        matches!(verdict, WitnessVerdict::CouldNotRun),
        "{verdict:?}"
    );
}

/// Runs the test `name` in a process of its own, where it may lower the limit
/// of threads of the user. The system does not hold root to that limit.
fn alone(name: &str) {
    let ran = std::process::Command::new(std::env::current_exe().unwrap())
        .args([name, "--exact", "--ignored", "--nocapture"])
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&ran.stdout);
    let why = String::from_utf8_lossy(&ran.stderr);
    assert!(ran.status.success(), "{said}{why}");
    assert!(said.contains("1 passed"), "{said}");
}

/// The system gives this process no more threads until the soft limit is
/// raised again. Answers the limit from before.
fn give_no_more_threads() -> Rlimit {
    let before = getrlimit(Resource::Nproc);
    let none = Rlimit {
        current: Some(1),
        ..before
    };
    setrlimit(Resource::Nproc, none).unwrap();
    before
}

#[test]
#[ignore = "a_check_that_gets_no_thread_is_made_when_one_is_given runs it"]
fn no_thread_for_a_while() {
    let file = file_of(1);
    let limited = !is_root();
    // Made before the limit: it raises it again.
    let (lower, lowered) = std::sync::mpsc::channel::<Rlimit>();
    let raise = std::thread::spawn(move || {
        let before = lowered.recv().unwrap();
        std::thread::sleep(Duration::from_millis(500));
        setrlimit(Resource::Nproc, before).unwrap();
    });
    lower.send(give_no_more_threads()).unwrap();
    assert_eq!(std::thread::Builder::new().spawn(|| ()).is_err(), limited);

    let verdict = check_with(&file, None, LONG, File::sync_data);

    assert!(matches!(verdict, WitnessVerdict::Ok), "{verdict:?}");
    raise.join().unwrap();
}

#[test]
fn a_check_that_gets_no_thread_is_made_when_one_is_given() {
    alone("witness::tests::no_thread_for_a_while");
}

fn is_root() -> bool {
    rustix::process::geteuid().is_root()
}
