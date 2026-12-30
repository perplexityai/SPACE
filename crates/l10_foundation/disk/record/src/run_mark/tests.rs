use std::future::Future;
use std::pin::{Pin, pin};
use std::task::{Context, Poll, Waker};

use super::*;

fn word(path: &Path) -> RunWord {
    read_run_mark(path).unwrap().unwrap().word
}

fn begun(path: &Path) -> CheckId {
    begin_run_mark_check(path).unwrap().unwrap().check
}

fn made() -> (tempfile::TempDir, PathBuf, RunMark) {
    let temp = tempfile::tempdir().unwrap();
    let path = run_mark_path(&temp.path().join("made-up.sock"), uuid::Uuid::from_u128(1));
    let mark = RunMark::create(&path, 7, "made-up-boot", &path.with_extension("opened")).unwrap();
    (temp, path, mark)
}

#[test]
fn the_word_is_good_again_only_when_the_last_flush_has_ended() {
    let (_temp, path, mark) = made();
    let first = mark.begin_flush().unwrap();
    let second = mark.begin_flush().unwrap();
    drop(mark.end_flush(first, true));
    assert_eq!(word(&path), RunWord::Flushing);
    drop(mark.end_flush(second, true));
    assert_eq!(word(&path), RunWord::Good);
}

#[test]
fn failed_stays_also_when_another_holder_of_the_file_put_it_there() {
    let (_temp, path, mark) = made();
    let flush = mark.begin_flush().unwrap();
    set_run_mark_failed(&path).unwrap();
    drop(mark.end_flush(flush, true));
    assert_eq!(word(&path), RunWord::Failed);
    assert!(mark.is_failed().unwrap());
    assert!(!mark.reads_good());
    assert!(RunMark::take_over(&path, 8, "made-up-boot").is_err());
    assert_eq!(word(&path), RunWord::Failed);
}

#[test]
fn a_process_that_ends_in_a_flush_leaves_no_good_word() {
    let (_temp, path, mark) = made();
    let _flush = mark.begin_flush().unwrap();
    drop(mark);
    assert_eq!(word(&path), RunWord::Flushing);
    assert!(RunMark::take_over(&path, 8, "made-up-boot").is_err());
}

#[test]
fn a_new_server_takes_over_only_a_good_word_of_this_boot() {
    let (_temp, path, mark) = made();
    drop(mark);
    assert!(RunMark::take_over(&path, 8, "another-made-up-boot").is_err());
    RunMark::take_over(&path, 8, "made-up-boot").unwrap();
    assert_eq!(read_run_mark(&path).unwrap().unwrap().owner_tag, 8);
    std::fs::write(&path, b"good").unwrap();
    read_run_mark(&path).unwrap_err();
    assert!(RunMark::take_over(&path, 8, "made-up-boot").is_err());
}

#[test]
fn a_failure_stored_while_a_server_takes_over_stays() {
    let (_temp, path, mark) = made();
    drop(mark);
    let mut storing = None;
    let taken = RunMark::take_over_after(&path, 8, "made-up-boot", || {
        let of = path.clone();
        let (done, stored) = std::sync::mpsc::channel();
        storing = Some(std::thread::spawn(move || {
            set_run_mark_failed(&of).unwrap();
            let _ = done.send(());
        }));
        // It cannot end while the file is locked.
        let _ = stored.recv_timeout(std::time::Duration::from_millis(500));
    });
    taken.unwrap();
    storing.unwrap().join().unwrap();
    assert_eq!(word(&path), RunWord::Failed);
}

#[test]
fn a_word_that_does_not_read_becomes_failed_and_nothing_else() {
    let (_temp, path, mark) = made();
    let file = OpenOptions::new().write(true).open(&path).unwrap();
    file.write_all_at(b"??????", 0).unwrap();
    assert!(mark.begin_flush().is_none());
    assert_eq!(word(&path), RunWord::Failed);
    assert_eq!(word(&path), RunWord::Failed);
    assert!(!mark.reads_good());
}

/// A word that stays good after a failure would be taken over by the next
/// server.
#[test]
fn a_word_that_cannot_be_stored_does_not_stay_good() {
    let (_temp, path, mark) = made();
    mark.state().file = File::open(&path).unwrap();
    mark.fail();
    assert!(mark.is_unwritable());
    let left = read_run_mark(&path).unwrap().map(|written| written.word);
    assert_eq!(left, None);
}

#[test]
fn a_word_damaged_during_a_flush_never_reads_good_again() {
    for rest in [false, true] {
        let (_temp, path, mark) = made();
        let flush = mark.begin_flush().unwrap();
        let file = OpenOptions::new().write(true).open(&path).unwrap();
        // The word, or what stands after it.
        let at = if rest { 10 } else { 0 };
        file.write_all_at(b"??????", at).unwrap();
        drop(mark.end_flush(flush, true));
        assert!(!mark.reads_good(), "{rest}");
        assert!(mark.is_failed().unwrap(), "{rest}");
        assert!(mark.is_unwritable(), "{rest}");
        set_run_mark_failed(&path).unwrap();
    }
}

#[test]
fn no_flush_takes_the_mark_of_a_check_away() {
    for started_before in [false, true] {
        let (_temp, path, mark) = made();
        let early = started_before.then(|| mark.begin_flush().unwrap());
        let check = begun(&path);
        let flush = early.unwrap_or_else(|| mark.begin_flush().unwrap());
        drop(mark.end_flush(flush, true));
        assert_eq!(word(&path), RunWord::Checking, "{started_before}");
        assert!(!mark.reads_good(), "{started_before}");
        assert_eq!(begin_run_mark_check(&path).unwrap(), None);
        end_run_mark_check(
            &path,
            7,
            "made-up-boot",
            check,
            CheckProof::NotUpToProgramEnd,
        )
        .unwrap();
        assert_eq!(word(&path), RunWord::Good, "{started_before}");
    }
}

#[test]
fn a_check_that_ends_in_a_flush_leaves_the_word_of_the_flush() {
    let (_temp, path, mark) = made();
    let flush = mark.begin_flush().unwrap();
    let check = begun(&path);
    end_run_mark_check(&path, 7, "made-up-boot", check, CheckProof::UpToProgramEnd).unwrap();
    assert_eq!(word(&path), RunWord::Flushing);
    drop(mark.end_flush(flush, true));
    assert_eq!(word(&path), RunWord::Good);
}

#[test]
fn a_check_of_an_ended_writer_passes_no_flush_and_no_failure() {
    for (in_flush, failed, found, left) in [
        (false, false, EndedCheck::Passed, RunWord::Passed),
        (true, false, EndedCheck::UnsettledFlush, RunWord::Flushing),
        (false, true, EndedCheck::Failed, RunWord::Failed),
    ] {
        let (_root, path, mark) = made();
        let _flush = in_flush.then(|| mark.begin_flush().unwrap());
        let check = begun(&path);
        if failed {
            set_run_mark_failed(&path).unwrap();
        }
        let answer = end_run_mark_check_of_ended(&path, 7, "made-up-boot", check).unwrap();
        assert_eq!((answer, word(&path)), (found, left));
    }
}

#[test]
fn a_left_over_flush_is_not_good_until_a_witness_settles_it() {
    for (good, left) in [(true, RunWord::Passed), (false, RunWord::Failed)] {
        let (_temp, path, mark) = made();
        let _flush = mark.begin_flush().unwrap();
        let opened = path.with_extension("opened");
        let check = begun(&path);
        settle_ended_flush(&path, 7, "made-up-boot", check, true).unwrap_err();
        let found = end_run_mark_check_of_ended(&path, 7, "made-up-boot", check).unwrap();
        assert_eq!(found, EndedCheck::UnsettledFlush);
        assert!(RunMark::take_over(&path, 8, "made-up-boot").is_err());
        assert!(RunMark::create(&path, 8, "made-up-boot", &opened).is_err());
        settle_ended_flush(&path, 8, "made-up-boot", check, good).unwrap_err();
        settle_ended_flush(&path, 7, "made-up-boot", check, good).unwrap();
        assert_eq!(word(&path), left);
    }
}

#[test]
fn a_witness_is_asked_about_a_left_over_flush_once() {
    let (_temp, path, mark) = made();
    let _flush = mark.begin_flush().unwrap();
    // Nobody was asked, so there is no answer to store.
    let (_other_temp, other_path, _other) = made();
    let foreign = begun(&other_path);
    settle_ended_flush(&path, 7, "made-up-boot", foreign, true).unwrap_err();
    let check = begun(&path);
    // The process that asked ends before it stores the answer.
    for _ in 0..2 {
        assert_eq!(begin_run_mark_check(&path).unwrap(), None);
        let found = end_run_mark_check_of_ended(&path, 7, "made-up-boot", check).unwrap();
        assert_eq!(found, EndedCheck::UnsettledFlush);
    }
    assert_eq!(begin_run_mark_check(&path).unwrap(), None);
    assert_eq!(word(&path), RunWord::Flushing);
}

#[test]
fn a_bad_witness_answer_fails_a_passed_word() {
    let (_temp, path, _mark) = made();
    let check = begun(&path);
    end_run_mark_check_of_ended(&path, 7, "made-up-boot", check).unwrap();
    assert_eq!(word(&path), RunWord::Passed);
    settle_ended_flush(&path, 7, "made-up-boot", check, false).unwrap();
    assert_eq!(word(&path), RunWord::Failed);
}

#[test]
fn a_server_whose_flush_failed_is_not_excused_as_superseded() {
    let (_temp, path, mark) = made();
    let _successor = RunMark::take_over(&path, 8, "made-up-boot").unwrap();
    assert!(mark.is_superseded().unwrap());
    mark.fail();
    assert!(!mark.is_superseded().unwrap());
}

/// A reader of the layout before wants a new line at the end. A file of that
/// layout has no byte for a check, so its good word proves nothing here.
#[test]
fn neither_layout_reads_a_file_of_the_other() {
    let (_temp, path, mark) = made();
    drop(mark);
    let closed = std::fs::read(&path).unwrap();
    begun(&path);
    let open = std::fs::read(&path).unwrap();
    assert_eq!(open.len(), closed.len());
    assert_ne!(closed.last(), Some(&b'\n'));
    assert_ne!(open.last(), Some(&b'\n'));
    let mut before = closed;
    *before.last_mut().unwrap() = b'\n';
    std::fs::write(&path, before).unwrap();
    read_run_mark(&path).unwrap_err();
    assert!(RunMark::take_over(&path, 8, "made-up-boot").is_err());
}

#[test]
fn only_a_missing_file_reads_as_none() {
    use std::os::unix::fs::{PermissionsExt as _, symlink};

    let (temp, path, mark) = made();
    drop(mark);
    let none = read_run_mark(&temp.path().join("none"));
    assert!(none.unwrap().is_none());
    read_run_mark(temp.path()).unwrap_err();
    let link = temp.path().join("link");
    symlink(&path, &link).unwrap();
    read_run_mark(&link).unwrap_err();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).unwrap();
    // Root opens a file of any mode, so for root this reads.
    assert!(!matches!(read_run_mark(&path), Ok(None)));
}

#[test]
fn a_failed_word_reads_failed_while_a_check_is_open_and_after_it() {
    let (_temp, path, mark) = made();
    let check = begun(&path);
    set_run_mark_failed(&path).unwrap();
    assert_eq!(word(&path), RunWord::Failed);
    assert!(mark.begin_flush().is_none());
    assert_eq!(word(&path), RunWord::Failed);
    end_run_mark_check(&path, 7, "made-up-boot", check, CheckProof::UpToProgramEnd).unwrap();
    assert_eq!(word(&path), RunWord::Failed);
}

#[test]
fn a_failure_is_in_the_file_and_a_later_good_flush_leaves_it() {
    let (_temp, path, mark) = made();
    mark.fail();
    assert_eq!(word(&path), RunWord::Failed);
    assert!(mark.is_failed().unwrap());
    assert!(mark.begin_flush().is_none());
    assert_eq!(word(&path), RunWord::Failed);
}

#[test]
fn a_holder_that_failed_reads_not_good_also_over_a_good_file() {
    let (_temp, path, mark) = made();
    mark.fail();
    let file = OpenOptions::new().write(true).open(&path).unwrap();
    file.write_all_at(b"good  ", 0).unwrap();
    assert_eq!(word(&path), RunWord::Good);
    assert!(!mark.reads_good());
}

/// Every read of this handle is an error, and a write of it would be good.
fn unread(path: &Path) -> File {
    OpenOptions::new().write(true).open(path).unwrap()
}

#[test]
fn a_flush_that_cannot_read_the_word_does_not_begin_and_says_nothing() {
    let (_temp, path, mark) = made();
    mark.state().file = unread(&path);
    assert!(mark.begin_flush().is_none());
    assert_eq!(word(&path), RunWord::Good);
    assert!(!mark.has_failed() && !mark.is_unwritable());
    mark.state().file = open(&path).unwrap();
    let flush = mark.begin_flush().unwrap();
    drop(mark.end_flush(flush, true));
    assert_eq!(word(&path), RunWord::Good);
}

#[test]
fn a_flush_that_cannot_read_the_word_at_its_end_leaves_it_in_a_flush() {
    let (_temp, path, mark) = made();
    let flush = mark.begin_flush().unwrap();
    mark.state().file = unread(&path);
    assert_eq!(now(mark.end_flush(flush, true)), Poll::Ready(false));
    assert_eq!(word(&path), RunWord::Flushing);
    assert!(!mark.has_failed() && !mark.is_unwritable());
    mark.state().file = open(&path).unwrap();
    let flush = mark.begin_flush().unwrap();
    assert_eq!(now(mark.end_flush(flush, true)), Poll::Ready(true));
    assert_eq!(word(&path), RunWord::Good);
}

#[test]
fn a_flush_is_told_when_the_word_did_not_take_it() {
    let (_temp, path, mark) = made();
    mark.state().file = unread(&path);
    assert!(mark.begin_flush().is_none());
    mark.says_good().unwrap_err();
    mark.state().file = open(&path).unwrap();
    let flush = mark.begin_flush().unwrap();
    mark.state().file = unread(&path);
    assert_eq!(now(mark.end_flush(flush, true)), Poll::Ready(false));
}

/// Takes the word of `mark` through `spoil`, so that no failure can be stored,
/// and reports one.
fn fails_unstored(path: &Path, mark: &RunMark, held: File) {
    mark.state().file = held;
    mark.fail();
    assert!(mark.is_unwritable());
    assert!(!path.exists(), "the word is left");
}

#[test]
fn a_failure_that_cannot_be_stored_keeps_a_word_that_cannot_be_opened() {
    if ran_as_another_user() {
        return;
    }
    let (_temp, path, mark) = made();
    let held = OpenOptions::new()
        .read(true)
        .custom_flags(nix::libc::O_PATH)
        .open(&path)
        .unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o000)).unwrap();
    File::open(&path).unwrap_err();
    mark.state().file = held;
    mark.fail();
    assert!(mark.is_unwritable());
    assert!(path.exists(), "the word is removed");
}

#[test]
fn a_failure_that_cannot_be_stored_removes_a_word_in_a_flush() {
    let (_temp, path, mark) = made();
    let _flush = mark.begin_flush().unwrap();
    let held = File::open(&path).unwrap();
    fails_unstored(&path, &mark, held);
}

#[test]
fn a_failure_that_cannot_be_stored_removes_the_word_of_an_open_check() {
    let (_temp, path, mark) = made();
    let check = begun(&path);
    let held = File::open(&path).unwrap();
    fails_unstored(&path, &mark, held);
    end_run_mark_check(&path, 7, "made-up-boot", check, CheckProof::UpToProgramEnd).unwrap_err();
}

/// Root writes and removes whatever a mode says, and CI runs as root. As root
/// this runs the calling test again as another user, checks that it passed and
/// answers true: the caller then returns.
pub(crate) fn ran_as_another_user() -> bool {
    use std::os::unix::process::CommandExt as _;

    // The owner of this entry is the effective user.
    if fs::metadata("/proc/self").unwrap().uid() != 0 {
        return false;
    }
    let thread = std::thread::current();
    let name = thread.name().unwrap();
    let mut command = std::process::Command::new("/proc/self/exe");
    command.args(["--exact", name]).uid(65534).gid(65534);
    // That user may be kept out of the temporary directory of root.
    command.env("TMPDIR", "/tmp");
    let (_, output) =
        pplx_space_test_env::run_command(&mut command, Duration::from_secs(60)).unwrap();
    let said = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && said.contains("test result: ok. 1 passed;"),
        "{name} as another user: {}\n{said}\n{}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    true
}

#[test]
fn only_the_held_word_that_does_not_read_failed_is_removed() {
    if ran_as_another_user() {
        return;
    }
    let (temp, path, mark) = made();
    let held = File::open(&path).unwrap();
    drop(RunMark::create(&path, 8, "made-up-boot", &path.with_extension("opened")).unwrap());
    assert!(!remove_run_mark_unless_failed(&path, WordOf::Held(&held)).unwrap());
    assert_eq!(word(&path), RunWord::Good);
    set_run_mark_failed(&path).unwrap();
    // The run that the word names, so only failed keeps it.
    let of = WordOf::Run(read_run_mark(&path).unwrap().unwrap().run);
    assert!(!remove_run_mark_unless_failed(&path, of).unwrap());
    assert_eq!(word(&path), RunWord::Failed);
    fs::remove_file(&path).unwrap();
    assert!(!remove_run_mark_unless_failed(&path, of).unwrap());
    // With a folder that cannot be synced, no word there is not yet sure.
    let mode = |bits| fs::set_permissions(temp.path(), fs::Permissions::from_mode(bits)).unwrap();
    mode(0o300);
    let unsynced = remove_run_mark_unless_failed(&path, of);
    mode(0o700);
    unsynced.unwrap_err();
    drop(mark);
}

static NOT_REMOVED: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

#[test]
fn a_word_that_cannot_be_removed_is_reported() {
    if ran_as_another_user() {
        return;
    }
    let (temp, path, mark) = made();
    mark.report_to(|path, trouble| {
        if matches!(trouble, WordTrouble::NotRemoved(_)) {
            NOT_REMOVED.lock().unwrap().push(path.to_owned());
        }
    });
    mark.state().file = File::open(&path).unwrap();
    fs::set_permissions(temp.path(), fs::Permissions::from_mode(0o500)).unwrap();
    mark.fail();
    fs::set_permissions(temp.path(), fs::Permissions::from_mode(0o700)).unwrap();
    assert_eq!(*NOT_REMOVED.lock().unwrap(), [path]);
}

#[test]
fn no_flush_is_answered_good_after_another_holder_stored_a_failure() {
    let (_temp, path, mark) = made();
    let first = mark.begin_flush().unwrap();
    let second = mark.begin_flush().unwrap();
    set_run_mark_failed(&path).unwrap();
    assert_eq!(now(mark.end_flush(first, true)), Poll::Ready(false));
    assert_eq!(now(mark.end_flush(second, true)), Poll::Ready(false));
    assert!(mark.begin_flush().is_none());
}

#[test]
fn a_new_word_is_not_made_over_one_that_is_not_good() {
    for how in ["failed", "in a flush", "in a check", "unreadable"] {
        let (_temp, path, mark) = made();
        let under_way;
        match how {
            "failed" => mark.fail(),
            "in a flush" => {
                under_way = mark.begin_flush();
                assert!(under_way.is_some());
            }
            "in a check" => assert!(begin_run_mark_check(&path).unwrap().is_some()),
            _ => fs::write(&path, b"good").unwrap(),
        }
        let left = fs::read(&path).unwrap();
        assert!(
            RunMark::create(&path, 8, "made-up-boot", &path.with_extension("opened")).is_err(),
            "{how}"
        );
        assert_eq!(fs::read(&path).unwrap(), left, "{how}");
    }
}

#[test]
fn a_store_in_a_replaced_file_is_an_error() {
    let (_temp, path, mark) = made();
    drop(mark);
    let other = path.with_extension("other");
    let held = open(&path).unwrap();
    let replace = || {
        fs::copy(&path, &other).unwrap();
        fs::rename(&other, &path).unwrap();
    };
    RunMark::take_over_after(&path, 8, "made-up-boot", replace)
        .err()
        .unwrap();
    change(&held, &path, FAILED, None, None).err().unwrap();
}

#[test]
fn a_boot_id_that_does_not_fit_is_refused() {
    let (_temp, path, mark) = made();
    drop(mark);
    assert!(RunMark::create(&path, 8, "made-up-é", &path.with_extension("opened")).is_err());
    assert!(RunMark::take_over(&path, 8, "made-up-é").is_err());
    assert_eq!(word(&path), RunWord::Good);
}

#[test]
fn overlapping_writes_of_an_end_mark_each_succeed() {
    let temp = tempfile::tempdir().unwrap();
    fs::create_dir(temp.path().join(crate::END_DIR)).unwrap();
    std::thread::scope(|scope| {
        for owner_tag in 0..8 {
            let directory = temp.path();
            scope.spawn(move || {
                let mark = crate::EndMark {
                    device_id: 1,
                    owner_tag,
                    boot_id: "made-up-boot".to_owned(),
                };
                for _ in 0..20 {
                    crate::write_end_mark(directory, &mark).unwrap();
                }
            });
        }
    });
    assert!(crate::read_end_mark(temp.path()).unwrap().is_some());
    assert_eq!(
        fs::read_dir(temp.path().join(crate::END_DIR))
            .unwrap()
            .count(),
        1
    );
}

fn poll(answer: Pin<&mut impl Future<Output = bool>>) -> Poll<bool> {
    answer.poll(&mut Context::from_waker(Waker::noop()))
}

fn now(answer: impl Future<Output = bool>) -> Poll<bool> {
    poll(pin!(answer))
}

#[test]
fn a_flush_is_answered_once_those_begun_before_its_end_have_ended() {
    let (_temp, path, mark) = made();
    let [first, second] = [(); 2].map(|()| mark.begin_flush().unwrap());
    let mut waits = pin!(mark.end_flush(first, true));
    assert_eq!(poll(waits.as_mut()), Poll::Pending);
    let later = mark.begin_flush().unwrap();
    let mut next = pin!(mark.end_flush(second, true));
    assert_eq!(poll(waits.as_mut()), Poll::Ready(true));
    assert_eq!(poll(next.as_mut()), Poll::Pending);
    assert_eq!(word(&path), RunWord::Flushing);
    assert_eq!(now(mark.end_flush(later, true)), Poll::Ready(true));
    assert_eq!(poll(next.as_mut()), Poll::Ready(true));
    assert_eq!(word(&path), RunWord::Good);

    let [first, unrun] = [(); 2].map(|()| mark.begin_flush().unwrap());
    let mut waits = pin!(mark.end_flush(first, true));
    mark.flush_not_run(unrun);
    assert_eq!(poll(waits.as_mut()), Poll::Ready(true));
    assert_eq!(word(&path), RunWord::Flushing);
}

#[test]
fn a_waiting_flush_is_not_good_when_an_earlier_one_fails_or_never_ends() {
    for how in ["ends badly", "failed elsewhere", "never ends", "dropped"] {
        let (_temp, path, mark) = made();
        let [first, other] = [(); 2].map(|()| mark.begin_flush().unwrap());
        let mut waits = pin!(mark.end_flush(first, true));
        assert_eq!(poll(waits.as_mut()), Poll::Pending, "{how}");
        match how {
            "ends badly" => assert_eq!(now(mark.end_flush(other, false)), Poll::Ready(false)),
            "failed elsewhere" => {
                set_run_mark_failed(&path).unwrap();
                assert_eq!(now(mark.end_flush(other, true)), Poll::Ready(false));
            }
            "never ends" => {
                let later = mark.begin_flush().unwrap();
                let mut next = pin!(mark.end_flush(later, true));
                assert_eq!(poll(next.as_mut()), Poll::Pending);
                assert_eq!(word(&path), RunWord::Flushing);
                mark.fail();
                assert_eq!(poll(next.as_mut()), Poll::Ready(false));
            }
            // As a panic drops it: a failure, stored.
            _ => {
                drop(other);
                assert_eq!(word(&path), RunWord::Failed);
                assert!(mark.begin_flush().is_none());
            }
        }
        assert_eq!(poll(waits.as_mut()), Poll::Ready(false), "{how}");
    }
}

#[test]
fn a_held_word_is_not_good_while_a_check_is_asked_for() {
    let (_temp, path, mark) = made();
    fs::write(run_mark_unbegun_path(&path, 7), b"").unwrap();
    assert!(!mark.reads_good());
}

#[test]
fn the_end_of_a_check_of_another_serve_leaves_it_open() {
    let (_temp, path, _mark) = made();
    let check = begun(&path);
    assert!(
        end_run_mark_check(&path, 8, "made-up-boot", check, CheckProof::UpToProgramEnd).is_err()
    );
    end_run_mark_check_of_ended(&path, 7, "another-boot", check).unwrap_err();
    assert_eq!(word(&path), RunWord::Checking);
}

#[test]
fn a_word_that_cannot_be_read_is_not_known_as_not_failed() {
    let (_temp, path, mark) = made();
    mark.state().file = unread(&path);
    mark.is_failed().unwrap_err();
    mark.state().file = open(&path).unwrap();
    fs::write(&path, b"good").unwrap();
    assert!(mark.is_failed().unwrap());
}

#[test]
fn a_removal_waits_for_a_store_and_leaves_no_good_word_behind() {
    let (_temp, path, mark) = made();
    let held = open(&path).unwrap();
    held.lock().unwrap();
    let of = path.clone();
    let run = WordOf::Run(mark.run_id());
    let removal = std::thread::spawn(move || remove_run_mark_unless_failed(&of, run).unwrap());
    // It cannot end while the file is locked.
    std::thread::sleep(std::time::Duration::from_millis(500));
    held.write_all_at(FAILED, 0).unwrap();
    held.unlock().unwrap();
    assert!(!removal.join().unwrap());
    held.write_all_at(GOOD, 0).unwrap();
    assert!(remove_run_mark_unless_failed(&path, run).unwrap());
    assert!(!mark.reads_good());
    assert!(mark.is_failed().unwrap());
}

#[test]
fn no_word_is_made_after_the_first_start() {
    let (temp, path, mark) = made();
    drop(mark);
    fs::remove_file(&path).unwrap();
    let opened = temp.path().join("opened");
    fs::write(&opened, b"").unwrap();
    assert!(RunMark::create(&path, 8, "made-up-boot", &opened).is_err());
    assert!(!path.exists());
}

#[test]
fn a_clear_leaves_a_mark_that_was_not_the_one_seen() {
    let temp = tempfile::tempdir().unwrap();
    fs::create_dir(temp.path().join(crate::END_DIR)).unwrap();
    let mark = |owner_tag| crate::EndMark {
        device_id: 1,
        owner_tag,
        boot_id: "made-up-boot".to_owned(),
    };
    let first = crate::write_end_mark(temp.path(), &mark(7)).unwrap();
    let second = crate::write_end_mark(temp.path(), &mark(8)).unwrap();
    assert!(!crate::clear_end_mark(temp.path(), &first).unwrap());
    let there = crate::read_end_mark(temp.path()).unwrap();
    assert_eq!(there, Some(second.clone()));
    assert!(crate::clear_end_mark(temp.path(), &second).unwrap());
    assert_eq!(crate::read_end_mark(temp.path()).unwrap(), None);
}

#[test]
fn a_clear_of_an_earlier_publication_leaves_the_same_mark_published_again() {
    let temp = tempfile::tempdir().unwrap();
    fs::create_dir(temp.path().join(crate::END_DIR)).unwrap();
    let mark = crate::EndMark {
        device_id: 1,
        owner_tag: 7,
        boot_id: "made-up-boot".to_owned(),
    };
    let first = crate::write_end_mark(temp.path(), &mark).unwrap();
    let second = crate::write_end_mark(temp.path(), &mark).unwrap();
    assert!(!crate::clear_end_mark(temp.path(), &first).unwrap());
    let there = crate::read_end_mark(temp.path()).unwrap();
    assert_eq!(there, Some(second));
}

#[test]
fn a_retried_end_of_a_check_leaves_a_newer_one_open() {
    let (_temp, path, _mark) = made();
    let first = begun(&path);
    let proof = CheckProof::NotUpToProgramEnd;
    end_run_mark_check(&path, 7, "made-up-boot", first, proof).unwrap();
    let second = begun(&path);
    end_run_mark_check(&path, 7, "made-up-boot", first, proof).unwrap_err();
    end_run_mark_check_of_ended(&path, 7, "made-up-boot", first).unwrap_err();
    settle_ended_flush(&path, 7, "made-up-boot", first, true).unwrap_err();
    assert_eq!(word(&path), RunWord::Checking);
    end_run_mark_check(&path, 7, "made-up-boot", second, proof).unwrap();
    assert_eq!(word(&path), RunWord::Good);
}

/// A caller that lost a write and holds no file must not take away the word of
/// a run that began after it, also one of the same owner tag.
#[test]
fn a_removal_by_path_keeps_the_good_word_of_a_newer_run() {
    let (_temp, path, mark) = made();
    let lost = mark.run_id();
    drop(mark);
    let opened = path.with_extension("opened");
    let newer = RunMark::create(&path, 7, "made-up-boot", &opened).unwrap();
    assert!(!remove_run_mark_unless_failed(&path, WordOf::Run(lost)).unwrap());
    assert_eq!(word(&path), RunWord::Good);
    assert!(newer.reads_good());
}

#[test]
fn a_word_of_format_v1_is_refused_by_name_and_kept() {
    let (_temp, path, mark) = made();
    drop(mark);
    let old = format!("good   {:020} {:<40}.", 7, "made-up-boot");
    fs::write(&path, &old).unwrap();
    let refused = read_run_mark(&path).unwrap_err();
    assert!(refused.to_string().contains("format v1"), "{refused}");
    assert!(RunMark::take_over(&path, 8, "made-up-boot").is_err());
    let any = WordOf::Run(RunId(Uuid::now_v7()));
    let kept = remove_run_mark_unless_failed(&path, any).unwrap_err();
    assert!(kept.to_string().contains("format v1"), "{kept}");
    assert_eq!(fs::read_to_string(&path).unwrap(), old);
}

#[test]
fn overlapping_writes_of_a_hand_over_each_succeed() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("volume.takeover");
    let takeover = |recovery_at_ms| Takeover {
        recovery_at_ms,
        boot_id: "made-up-boot".to_owned(),
        data: (1, 2),
        index: (1, 3),
    };
    std::thread::scope(|scope| {
        for at in 0..8 {
            let path = &path;
            scope.spawn(move || {
                for _ in 0..20 {
                    write_takeover(path, &takeover(at)).unwrap();
                }
            });
        }
    });
    let read = read_takeover(&path).unwrap();
    assert_eq!(read, takeover(read.recovery_at_ms));
    assert_eq!(fs::read_dir(temp.path()).unwrap().count(), 1);
}

#[test]
fn overlapping_starts_leave_one_good_word() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("mark");
    let opened = temp.path().join("opened");
    for _ in 0..50 {
        let marks: Vec<RunMark> = std::thread::scope(|scope| {
            let starts: Vec<_> = (0..4)
                .map(|tag| {
                    let (path, opened) = (&path, &opened);
                    scope.spawn(move || RunMark::create(path, tag, "made-up-boot", opened).ok())
                })
                .collect();
            starts
                .into_iter()
                .filter_map(|s| s.join().unwrap())
                .collect()
        });
        assert_eq!(marks.iter().filter(|mark| mark.reads_good()).count(), 1);
        assert_eq!(fs::read_dir(temp.path()).unwrap().count(), 1);
        fs::remove_file(&path).unwrap();
    }
}

#[test]
fn a_flush_of_another_mark_counts_out_nothing_and_fails_both() {
    for ran in [true, false] {
        let (_temp, path, mark) = made();
        let (_other_temp, other_path, other) = made();
        let [first, second] = [(); 2].map(|()| mark.begin_flush().unwrap());
        let foreign = other.begin_flush().unwrap();
        if ran {
            assert_eq!(now(mark.end_flush(foreign, true)), Poll::Ready(false));
        } else {
            mark.flush_not_run(foreign);
        }
        assert_eq!(word(&other_path), RunWord::Failed, "{ran}");
        assert_eq!(word(&path), RunWord::Failed, "{ran}");
        assert_eq!(now(mark.end_flush(second, true)), Poll::Ready(false));
        assert_eq!(now(mark.end_flush(first, true)), Poll::Ready(false));
        assert_eq!(word(&path), RunWord::Failed, "{ran}");
    }
}

#[test]
fn a_server_of_an_earlier_serve_writes_only_failed() {
    let (_temp, path, old) = made();
    let flush = old.begin_flush().unwrap();
    let file = OpenOptions::new().write(true).open(&path).unwrap();
    file.write_all_at(GOOD, 0).unwrap();
    let new = RunMark::take_over(&path, 8, "made-up-boot").unwrap();
    assert!(old.begin_flush().is_none());
    assert_eq!(word(&path), RunWord::Good);
    let _under_way = new.begin_flush().unwrap();
    assert_eq!(now(old.end_flush(flush, true)), Poll::Ready(false));
    assert_eq!(word(&path), RunWord::Flushing);
    old.fail();
    assert_eq!(word(&path), RunWord::Failed);
}

#[test]
fn a_server_of_an_earlier_serve_does_not_vouch_for_the_volume() {
    let (_temp, path, old) = made();
    let _new = RunMark::take_over(&path, 8, "made-up-boot").unwrap();
    assert!(!old.reads_good());
}

#[test]
fn only_a_word_of_another_owner_tag_says_superseded() {
    let (_temp, path, old) = made();
    assert!(!old.is_superseded().unwrap());
    let new = RunMark::take_over(&path, 8, "made-up-boot").unwrap();
    assert!(old.is_superseded().unwrap());
    assert!(!new.is_superseded().unwrap());
    fs::write(&path, b"good").unwrap();
    old.is_superseded().unwrap_err();
    fs::remove_file(&path).unwrap();
    old.is_superseded().unwrap_err();
}

#[test]
fn a_failed_word_stays_failed_after_a_create() {
    let (_temp, path, mark) = made();
    mark.fail();
    drop(mark);
    assert!(RunMark::create(&path, 8, "made-up-boot", &path.with_extension("opened")).is_err());
    assert_eq!(word(&path), RunWord::Failed);
}

#[test]
fn a_volume_that_failed_takes_no_new_flush() {
    let (_temp, path, mark) = made();
    mark.fail();
    assert!(mark.begin_flush().is_none());
    assert_eq!(word(&path), RunWord::Failed);
}

#[test]
fn another_holder_s_failure_refuses_the_next_flush() {
    let (_temp, path, mark) = made();
    set_run_mark_failed(&path).unwrap();
    assert!(mark.begin_flush().is_none());
    assert!(mark.has_failed());
    assert_eq!(word(&path), RunWord::Failed);
}

/// A lock limit for tests, and the time in which a call with it has answered.
const SHORT_LOCK_LIMIT: Duration = Duration::from_millis(200);
const SHORT_LOCK_ANSWER: Duration = Duration::from_millis(900);

#[test]
fn a_word_whose_file_is_held_is_not_passed_on_later() {
    let (_temp, path, mark) = made();
    drop(mark);
    let held = std::fs::File::open(&path).unwrap();
    held.lock().unwrap();

    let (say, said) = std::sync::mpsc::channel();
    let at = path.clone();
    let call = std::thread::spawn(move || {
        let late = pass_run_mark_on_within(&at, 8, "made-up-boot", SHORT_LOCK_LIMIT);
        say.send(late.map_err(|error| error.kind())).unwrap()
    });
    let late = said.recv_timeout(SHORT_LOCK_ANSWER);
    held.unlock().unwrap();
    call.join().unwrap();

    assert_eq!(late, Ok(Err(io::ErrorKind::TimedOut)));
    let written = read_run_mark(&path).unwrap().unwrap();
    assert_eq!((written.word, written.owner_tag), (RunWord::Good, 7));
}

/// Returns once another handle of this process than the caller's has `path`
/// open.
#[cfg(target_os = "linux")]
pub(crate) fn wait_for_second_open(path: &Path) {
    let end = std::time::Instant::now() + Duration::from_secs(2);
    let opens = || {
        let handles = fs::read_dir("/proc/self/fd").unwrap();
        let named = handles.filter_map(|handle| fs::read_link(handle.ok()?.path()).ok());
        named.filter(|named| named == path).count()
    };
    while opens() < 2 {
        assert!(
            std::time::Instant::now() < end,
            "nobody else opened the word"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// Runs `call` while the word at `path` is locked, and puts another word there
/// once the call has opened the first. The call must then fail.
#[cfg(target_os = "linux")]
fn fails_on_a_word_replaced_while_it_waited(path: &Path, call: fn(&Path) -> io::Result<()>) {
    let other = path.with_extension("other");
    let opened = path.with_extension("opened");
    drop(RunMark::create(&other, 7, "made-up-boot", &opened).unwrap());
    std::thread::scope(|scope| {
        // Locked in here: a panic drops the lock before the scope joins.
        let held = File::open(path).unwrap();
        held.lock().unwrap();
        let called = scope.spawn(|| call(path));
        wait_for_second_open(path);
        fs::rename(&other, path).unwrap();
        held.unlock().unwrap();
        called.join().unwrap().unwrap_err();
    });
}

#[cfg(target_os = "linux")]
#[test]
fn a_word_replaced_while_it_waited_to_be_passed_on_is_an_error() {
    let (temp, _, mark) = made();
    drop(mark);
    let path = temp.path().canonicalize().unwrap().join("word");
    drop(RunMark::create(&path, 7, "made-up-boot", &path.with_extension("opened")).unwrap());

    fails_on_a_word_replaced_while_it_waited(&path, |path| {
        pass_run_mark_on(path, 8, "made-up-boot")
    });
    let written = read_run_mark(&path).unwrap().unwrap();
    assert_eq!((written.word, written.owner_tag), (RunWord::Good, 7));
}

#[cfg(target_os = "linux")]
#[test]
fn a_word_replaced_while_its_dead_check_was_closed_keeps_its_note() {
    let (temp, _, mark) = made();
    drop(mark);
    let path = temp.path().canonicalize().unwrap().join("word");
    drop(RunMark::create(&path, 7, "made-up-boot", &path.with_extension("opened")).unwrap());
    let note = run_mark_unbegun_path(&path, 7);
    fs::write(&note, b"").unwrap();

    fails_on_a_word_replaced_while_it_waited(&path, |path| {
        close_dead_run_mark_check(path, 7, "made-up-boot")
    });

    assert!(note.exists(), "the note of the check is removed");
}

#[test]
fn a_word_with_a_check_that_has_not_begun_is_not_passed_on() {
    let (_temp, path, mark) = made();
    drop(mark);
    fs::write(run_mark_unbegun_path(&path, 7), b"").unwrap();

    pass_run_mark_on(&path, 8, "made-up-boot").unwrap();

    let written = read_run_mark(&path).unwrap().unwrap();
    assert_eq!((written.word, written.owner_tag), (RunWord::Good, 7));
    assert!(RunMark::take_over(&path, 8, "made-up-boot").is_err());
}

/// A server that may remove no name must still leave no good word behind a
/// failure that it could not store.
#[test]
fn a_word_that_takes_no_write_and_cannot_be_removed_is_cut() {
    use std::os::unix::fs::PermissionsExt as _;
    if ran_as_another_user() {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("word");
    drop(RunMark::create(&path, 1, "boot", &dir.path().join("opened")).unwrap());
    // A held file that is open to read only takes no write.
    let file = std::fs::File::open(&path).unwrap();
    let mark = RunMark::held(file, &path, 1, RunId(Uuid::now_v7()), false);
    let folder = |mode| std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(mode));
    folder(0o500).unwrap();
    mark.fail();
    folder(0o700).unwrap();
    assert!(mark.is_unwritable());
    let read = read_run_mark(&path).map_err(|error| error.kind());
    assert_eq!(read, Err(io::ErrorKind::InvalidData));
}

/// A server can hold the lock of its word. An end of a check that waited for
/// it without end would later say passed over the check that is open then.
#[test]
fn a_wait_for_the_lock_of_the_word_ends_and_writes_nothing_later() {
    let (_temp, path, _mark) = made();
    let check = begin_run_mark_check(&path).unwrap().unwrap().check;
    let held = std::fs::File::open(&path).unwrap();
    held.lock().unwrap();

    let calls: [fn(&Path, CheckId) -> io::Result<()>; 2] = [
        |path, check| {
            let limit = SHORT_LOCK_LIMIT;
            end_run_mark_check_of_ended_within(path, 7, "made-up-boot", check, limit).map(drop)
        },
        |path, _| begin_run_mark_check_within(path, SHORT_LOCK_LIMIT).map(drop),
    ];
    let calls = calls.map(|call| {
        let (say, said) = std::sync::mpsc::channel();
        let at = path.clone();
        let thread = std::thread::spawn(move || {
            say.send(call(&at, check).map_err(|error| error.kind()))
                .unwrap()
        });
        (thread, said)
    });
    let in_time = calls
        .each_ref()
        .map(|(_, said)| said.recv_timeout(SHORT_LOCK_ANSWER));
    held.unlock().unwrap();
    for (thread, _) in calls {
        thread.join().unwrap();
    }

    assert_eq!(in_time, [Ok(Err(io::ErrorKind::TimedOut)); 2]);
    assert_eq!(word(&path), RunWord::Checking);
}

/// A word that stays as it was can read good after a failure.
#[test]
fn a_word_that_takes_no_write_removal_or_cut_is_left() {
    use std::os::unix::fs::PermissionsExt as _;
    if ran_as_another_user() {
        return;
    }
    let (temp, path, mark) = made();
    drop(mark);
    let held = File::open(&path).unwrap();
    let mark = RunMark::held(held, &path, 1, RunId(Uuid::now_v7()), false);
    let mode = |path: &Path, bits| fs::set_permissions(path, fs::Permissions::from_mode(bits));
    mode(&path, 0o400).unwrap();
    mode(temp.path(), 0o500).unwrap();
    mark.fail();
    mode(temp.path(), 0o700).unwrap();
    mode(&path, 0o600).unwrap();
    assert!(mark.is_left());
    assert_eq!(word(&path), RunWord::Good);
}

#[test]
fn a_held_lock_does_not_keep_a_store_of_a_failure_for_good() {
    let (_temp, path, _mark) = made();
    let held = File::open(&path).unwrap();
    held.lock().unwrap();
    let (say, said) = std::sync::mpsc::channel();
    let of = path.clone();
    std::thread::spawn(move || say.send(store_failed_within(&of, Duration::from_millis(50))));
    let stored = said.recv_timeout(Duration::from_secs(10)).unwrap();
    assert_eq!(
        stored.map_err(|error| error.kind()),
        Err(io::ErrorKind::TimedOut)
    );
}
