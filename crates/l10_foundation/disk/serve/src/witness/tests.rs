use std::fs::File;
use std::io::{self, Seek, Write};
#[cfg(target_os = "linux")]
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

#[cfg(target_os = "linux")]
use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};

use super::{
    RETRY_PAUSE, WitnessVerdict, Work, check_after, check_with, check_witness, retried,
    spawn_sync_thread,
};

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

/// A clock that moves only when a test moves it, so no deadline passes because
/// a thread was late.
#[derive(Clone, Default)]
struct Clock(Arc<Mutex<Duration>>);

impl Clock {
    fn advance(&self, by: Duration) {
        *self.0.lock().unwrap() += by;
    }

    fn elapsed(&self) -> impl Fn() -> Duration + Clone + Send + 'static {
        let now = Arc::clone(&self.0);
        move || *now.lock().unwrap()
    }
}

/// A check under `clock`, whose caller waits for the answer only once the
/// thread of the syncs has done all it does. `before` runs on that thread ahead
/// of its work.
fn check_when_done(
    clock: &Clock,
    index: Option<&File>,
    before: impl FnOnce() + Send + 'static,
    sync: impl FnMut(&File) -> io::Result<()> + Send + 'static,
) -> WitnessVerdict {
    let (done, is_done) = mpsc::channel();
    let mut before = Some(before);
    let spawn = |work: Work| {
        let (done, before) = (done.clone(), before.take().unwrap());
        spawn_sync_thread(Box::new(move || {
            before();
            work();
            done.send(()).unwrap();
        }))
    };
    let given = move || is_done.recv().unwrap();
    check_after(
        &file_of(1),
        index,
        LONG,
        clock.elapsed(),
        spawn,
        given,
        sync,
    )
}

#[test]
fn a_sync_with_no_end_is_not_known_at_the_limit() {
    let (release, held) = mpsc::channel::<()>();
    let limit = Duration::from_millis(200);
    let since = Instant::now();
    let sync = move |_: &File| {
        let _ = held.recv();
        Ok(())
    };
    let verdict = check_after(
        &file_of(1),
        None,
        limit,
        // Only the wait for the answer takes time.
        || Duration::ZERO,
        spawn_sync_thread,
        || {},
        sync,
    );
    assert!(matches!(verdict, WitnessVerdict::NotKnown), "{verdict:?}");
    assert!(since.elapsed() >= limit);
    drop(release);
}

#[test]
fn one_limit_holds_for_both_files_together() {
    let (clock, index) = (Clock::default(), file_of(2));
    let (seen, synced) = mpsc::channel();
    let takes = clock.clone();
    let verdict = check_when_done(
        &clock,
        Some(&index),
        || {},
        move |_| {
            // Within the limit for one file, past it for two.
            takes.advance(LONG * 3 / 5);
            seen.send(()).unwrap();
            Ok(())
        },
    );
    assert!(matches!(verdict, WitnessVerdict::NotKnown), "{verdict:?}");
    assert_eq!(synced.iter().count(), 2);
}

/// The first sync alone uses up the limit. Gives the verdict and the lengths of
/// the files that were synced.
fn first_sync_uses_the_limit(answer: io::Result<()>) -> (WitnessVerdict, Vec<u64>) {
    let (clock, index) = (Clock::default(), file_of(2));
    let (seen, synced) = mpsc::channel();
    let takes = clock.clone();
    let mut answer = Some(answer);
    let verdict = check_when_done(
        &clock,
        Some(&index),
        || {},
        move |file| {
            takes.advance(LONG);
            seen.send(length(file)).unwrap();
            answer.take().unwrap_or(Ok(()))
        },
    );
    (verdict, synced.iter().collect())
}

#[test]
fn no_sync_of_the_index_starts_after_the_limit() {
    let (verdict, synced) = first_sync_uses_the_limit(Ok(()));
    assert!(matches!(verdict, WitnessVerdict::NotKnown), "{verdict:?}");
    assert_eq!(synced, [1]);
}

#[test]
fn an_error_of_a_sync_that_used_up_the_limit_is_kept() {
    let (verdict, synced) = first_sync_uses_the_limit(Err(io::ErrorKind::StorageFull.into()));
    assert!(
        matches!(&verdict, WitnessVerdict::Failed(error)
            if error.kind() == io::ErrorKind::StorageFull),
        "{verdict:?}"
    );
    assert_eq!(synced, [1]);
}

#[test]
fn a_check_that_panics_is_failed() {
    let verdict = check_with(&file_of(1), None, LONG, |_| panic!("the sync panics"));
    assert!(matches!(verdict, WitnessVerdict::Failed(_)), "{verdict:?}");
}

#[test]
fn a_check_that_panics_before_its_first_sync_could_not_run() {
    let panics = |work: Work| {
        spawn_sync_thread(Box::new(move || {
            // Dropped by the panic, not run.
            let _work = work;
            panic!("before the first sync");
        }))
    };
    let clock = Clock::default().elapsed();
    let verdict = check_after(&file_of(1), None, LONG, clock, panics, || {}, |_| Ok(()));
    assert!(
        matches!(verdict, WitnessVerdict::CouldNotRun(_)),
        "{verdict:?}"
    );
}

/// The answer is there when the caller looks, and no time is left.
#[test]
fn syncs_that_end_after_the_limit_are_not_ok_however_late_they_are_read() {
    let clock = Clock::default();
    let (seen, synced) = mpsc::channel();
    let takes = clock.clone();
    let verdict = check_when_done(
        &clock,
        None,
        || {},
        move |_| {
            takes.advance(LONG * 2);
            seen.send(()).unwrap();
            Ok(())
        },
    );
    assert!(matches!(verdict, WitnessVerdict::NotKnown), "{verdict:?}");
    assert_eq!(synced.iter().count(), 1);
}

#[test]
fn no_sync_starts_after_the_limit() {
    let clock = Clock::default();
    let (seen, synced) = mpsc::channel();
    let late = clock.clone();
    let verdict = check_when_done(
        &clock,
        None,
        move || late.advance(LONG * 2),
        move |_| {
            seen.send(()).unwrap();
            Ok(())
        },
    );
    assert!(matches!(verdict, WitnessVerdict::NotKnown), "{verdict:?}");
    assert_eq!(synced.iter().count(), 0, "the sync ran");
}

/// What a check of the data file alone says when its sync ends `took` after
/// the start.
fn alone_after(took: Duration) -> WitnessVerdict {
    let clock = Clock::default();
    let takes = clock.clone();
    check_when_done(
        &clock,
        None,
        || {},
        move |_| {
            takes.advance(took);
            Ok(())
        },
    )
}

#[test]
fn a_sync_is_ok_only_when_it_ends_before_the_limit() {
    let before = alone_after(LONG - Duration::from_nanos(1));
    assert!(matches!(before, WitnessVerdict::Ok), "{before:?}");
    let at = alone_after(LONG);
    assert!(matches!(at, WitnessVerdict::NotKnown), "{at:?}");
}

#[test]
fn an_error_of_the_data_file_alone_is_failed() {
    let full = |_: &File| Err(io::ErrorKind::StorageFull.into());
    let verdict = check_with(&file_of(1), None, LONG, full);
    assert!(
        matches!(&verdict, WitnessVerdict::Failed(error)
            if error.kind() == io::ErrorKind::StorageFull),
        "{verdict:?}"
    );
}

#[test]
fn a_panic_in_the_sync_of_the_index_is_failed() {
    let mut synced = 0;
    let verdict = check_with(&file_of(1), Some(&file_of(2)), LONG, move |_| {
        synced += 1;
        assert!(synced < 2, "the sync of the index panics");
        Ok(())
    });
    assert!(matches!(verdict, WitnessVerdict::Failed(_)), "{verdict:?}");
}

#[test]
fn a_check_with_no_time_could_not_run_and_syncs_nothing() {
    let (seen, synced) = mpsc::channel();
    let verdict = check_with(&file_of(1), None, Duration::ZERO, move |_| {
        seen.send(()).unwrap();
        Ok(())
    });
    assert!(
        matches!(&verdict, WitnessVerdict::CouldNotRun(error)
            if error.kind() == io::ErrorKind::TimedOut),
        "{verdict:?}"
    );
    assert_eq!(synced.iter().count(), 0);
}

/// The thread ends with nothing synced, and no time is left by then.
#[test]
fn a_thread_that_ends_at_the_limit_before_its_first_sync_is_not_known() {
    let clock = Clock::default();
    let late = clock.clone();
    let spawn = |work: Work| {
        let late = late.clone();
        let thread = std::thread::Builder::new().spawn(move || {
            // Dropped by the panic, not run.
            let _work = work;
            late.advance(LONG);
            panic!("before the first sync");
        })?;
        // Over before the caller looks for the answer.
        assert!(thread.join().is_err());
        Ok(())
    };
    let elapsed = clock.elapsed();
    let verdict = check_after(&file_of(1), None, LONG, elapsed, spawn, || {}, |_| Ok(()));
    assert!(matches!(verdict, WitnessVerdict::NotKnown), "{verdict:?}");
}

/// The system gives this process no more open files until the soft limit is
/// raised again. Answers the limit from before.
#[cfg(target_os = "linux")]
fn give_no_more_files() -> Rlimit {
    // A duplicate takes a number from 3 on: have 3 taken, then allow 4.
    let _three = std::mem::ManuallyDrop::new(File::open("/dev/null").unwrap());
    let before = getrlimit(Resource::Nofile);
    let none = Rlimit {
        current: Some(4),
        ..before
    };
    setrlimit(Resource::Nofile, none).unwrap();
    before
}

#[cfg(target_os = "linux")]
#[test]
fn a_check_that_gets_no_file_is_made_when_one_is_given() {
    if std::env::var_os(ALONE).is_none() {
        return alone("witness::tests::a_check_that_gets_no_file_is_made_when_one_is_given");
    }
    let file = file_of(1);
    let before = give_no_more_files();
    file.try_clone().unwrap_err();
    // The check looks at the time before a try and again after a refused one:
    // the second look raises the limit, so the first try was refused.
    let looks = Arc::new(AtomicUsize::new(0));
    let (seen, start) = (Arc::clone(&looks), Instant::now());
    let elapsed = move || {
        if seen.fetch_add(1, Ordering::SeqCst) == 1 {
            setrlimit(Resource::Nofile, before).unwrap();
        }
        start.elapsed()
    };

    let verdict = check_after(
        &file,
        None,
        LONG,
        elapsed,
        spawn_sync_thread,
        || {},
        File::sync_data,
    );

    assert!(matches!(verdict, WitnessVerdict::Ok), "{verdict:?}");
    assert!(looks.load(Ordering::SeqCst) > 2, "no second try");
}

#[cfg(target_os = "linux")]
#[test]
fn a_check_that_never_gets_a_file_could_not_run() {
    if std::env::var_os(ALONE).is_none() {
        return alone("witness::tests::a_check_that_never_gets_a_file_could_not_run");
    }
    let file = file_of(1);
    let before = give_no_more_files();

    let limit = Duration::from_millis(300);
    let verdict = check_with(&file, None, limit, File::sync_data);

    setrlimit(Resource::Nofile, before).unwrap();
    assert!(
        matches!(verdict, WitnessVerdict::CouldNotRun(_)),
        "{verdict:?}"
    );
}

#[test]
fn no_try_starts_after_the_limit() {
    let limit = RETRY_PAUSE * 5 / 2;
    let clock = Clock::default();
    let elapsed = clock.elapsed();
    let mut started = Vec::new();
    let done = retried(
        || limit.saturating_sub(elapsed()),
        |pause| clock.advance(pause),
        || -> io::Result<()> {
            started.push(elapsed());
            Err(io::ErrorKind::WouldBlock.into())
        },
    );
    assert_eq!(done.unwrap_err().kind(), io::ErrorKind::WouldBlock);
    assert_eq!(started, [Duration::ZERO, RETRY_PAUSE, RETRY_PAUSE * 2]);
}

#[test]
fn a_thread_that_fails_to_start_is_started_again() {
    let mut fails = 2;
    let spawn = |work: Work| {
        if fails > 0 {
            fails -= 1;
            return Err(io::ErrorKind::WouldBlock.into());
        }
        spawn_sync_thread(work)
    };
    let clock = Clock::default().elapsed();
    let verdict = check_after(
        &file_of(1),
        None,
        LONG,
        clock,
        spawn,
        || {},
        File::sync_data,
    );
    assert!(matches!(verdict, WitnessVerdict::Ok), "{verdict:?}");
    assert_eq!(fails, 0);
}

#[test]
fn a_thread_that_never_starts_could_not_run_and_says_why() {
    let clock = Clock::default();
    let mut tries = 0;
    let spawn = |_: Work| {
        tries += 1;
        clock.advance(LONG / 3);
        Err(io::ErrorKind::WouldBlock.into())
    };
    let verdict = check_after(
        &file_of(1),
        None,
        LONG,
        clock.elapsed(),
        spawn,
        || {},
        File::sync_data,
    );
    assert!(
        matches!(&verdict, WitnessVerdict::CouldNotRun(error)
            if error.kind() == io::ErrorKind::WouldBlock),
        "{verdict:?}"
    );
    assert_eq!(tries, 3);
}

/// Set in the process that may lower its limit of threads.
#[cfg(target_os = "linux")]
const ALONE: &str = "PPLX_SPACE_TEST_ALONE";

/// Runs the test `name` in a process of its own, where it may lower the limit
/// of threads of the user. The system does not hold root to that limit, so
/// root runs it as another user.
#[cfg(target_os = "linux")]
fn alone(name: &str) {
    use std::os::unix::process::CommandExt as _;

    // Reached through `/proc`, whatever the folders above the binary allow.
    let mut command = std::process::Command::new("/proc/self/exe");
    command
        .args([name, "--exact", "--nocapture"])
        .env(ALONE, "1");
    if rustix::process::geteuid().is_root() {
        // That user may be kept out of the temporary directory of root.
        command.uid(65534).gid(65534).env("TMPDIR", "/tmp");
    }
    let ran = command.output().unwrap();
    let said = String::from_utf8_lossy(&ran.stdout);
    let why = String::from_utf8_lossy(&ran.stderr);
    assert!(ran.status.success(), "{said}{why}");
    assert!(said.contains("test result: ok. 1 passed;"), "{said}{why}");
}

/// The system gives this process no more threads until the soft limit is
/// raised again. Answers the limit from before.
#[cfg(target_os = "linux")]
fn give_no_more_threads() -> Rlimit {
    let before = getrlimit(Resource::Nproc);
    let none = Rlimit {
        current: Some(1),
        ..before
    };
    setrlimit(Resource::Nproc, none).unwrap();
    before
}

#[cfg(target_os = "linux")]
#[test]
fn a_check_that_gets_no_thread_is_made_when_one_is_given() {
    if std::env::var_os(ALONE).is_none() {
        return alone("witness::tests::a_check_that_gets_no_thread_is_made_when_one_is_given");
    }
    let file = file_of(1);
    let before = give_no_more_threads();
    std::thread::Builder::new().spawn(|| ()).unwrap_err();
    let mut refused = 0;
    // The limit is raised only once the check has been refused a thread.
    let spawn = |work: Work| {
        spawn_sync_thread(work).inspect_err(|_| {
            refused += 1;
            setrlimit(Resource::Nproc, before).unwrap();
        })
    };

    let verdict = check_after(
        &file,
        None,
        LONG,
        Clock::default().elapsed(),
        spawn,
        || {},
        File::sync_data,
    );

    assert!(matches!(verdict, WitnessVerdict::Ok), "{verdict:?}");
    assert_eq!(refused, 1);
}
