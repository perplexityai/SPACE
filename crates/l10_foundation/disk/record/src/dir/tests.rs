use std::fs::Permissions;
use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _, symlink};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Barrier, mpsc};
use std::thread;
use std::time::Duration;

use nix::fcntl::{FcntlArg, FdFlag, fcntl};
use nix::sys::stat::{SFlag, mknod};
use pplx_space_atomic_file::AtomicWriteError;
use tempfile::TempDir;

use super::*;
use crate::tests::{assert_refused, id, malformed_as, record};
use crate::{Check, FailReason, MAX_ID_BYTES, MAX_NAME_BYTES, MAX_TEXT_BYTES, Malformed, to_bytes};

const BOOT: &str = "boot-a";

/// The longest that a call may take before a test says that it hangs.
const CAP: Duration = Duration::from_secs(10);

fn open() -> (TempDir, RecordDir) {
    let temp = tempfile::tempdir().unwrap();
    let dir = RecordDir::open(temp.path()).unwrap();
    (temp, dir)
}

/// A directory that holds `record`.
fn with(record: &Record) -> (TempDir, RecordDir) {
    let (temp, dir) = open();
    dir.create(record).unwrap();
    (temp, dir)
}

fn names(temp: &TempDir) -> Vec<String> {
    let entries = std::fs::read_dir(temp.path()).unwrap();
    let name = |entry: std::io::Result<std::fs::DirEntry>| entry.unwrap().file_name();
    let mut names: Vec<_> = entries
        .map(|entry| name(entry).into_string().unwrap())
        .collect();
    names.sort();
    names
}

fn started<T: Send + 'static>(call: impl FnOnce() -> T + Send + 'static) -> mpsc::Receiver<T> {
    let (done, is_done) = mpsc::channel();
    thread::spawn(move || {
        // The test may be gone when a late call ends.
        let _gone = done.send(call());
    });
    is_done
}

/// The bytes and the inode of the file at `name`.
fn file_at(temp: &TempDir, name: &str) -> (Vec<u8>, u64) {
    let path = temp.path().join(name);
    let inode = std::fs::metadata(&path).unwrap().ino();
    (std::fs::read(&path).unwrap(), inode)
}

/// The inode of what is at `name`, without following a symlink.
fn inode(temp: &TempDir, name: &str) -> u64 {
    std::fs::symlink_metadata(temp.path().join(name))
        .unwrap()
        .ino()
}

/// The record file's bytes and inode. A call wrote nothing when both are as
/// they were before it.
fn file(temp: &TempDir) -> (Vec<u8>, u64) {
    let path = temp.path().join(RECORD_FILE);
    let inode = std::fs::metadata(&path).unwrap().ino();
    (std::fs::read(&path).unwrap(), inode)
}

/// The directory as the list of syncs names it: its device and its inode.
fn place(temp: &TempDir) -> (u64, u64) {
    let metadata = std::fs::metadata(temp.path()).unwrap();
    (metadata.dev(), metadata.ino())
}

fn lock_is_free(dir: &RecordDir) -> bool {
    let lock = dir.open_own(LOCK_FILE, OFlag::O_RDWR).unwrap().unwrap();
    lock.try_lock().is_ok()
}

fn sealed(number: u128) -> SealedLayer {
    let file = format!("sealed-{number}");
    let local = LocalFile {
        file,
        digest: Some(format!("{number:064x}")),
    };
    SealedLayer {
        id: id(number),
        size: 77,
        local,
        key: None,
    }
}

fn next(number: u128) -> NewWrite {
    let (data, index) = (format!("data-{number}"), format!("index-{number}"));
    NewWrite {
        id: id(number),
        data,
        index,
    }
}

/// `start` after the seal of its write file 1000 with `sealed(1000)` and
/// `next(new)`.
fn after_seal(start: &Record, new: u128) -> Record {
    let (
        SealedLayer {
            id,
            size,
            local,
            key,
        },
        next,
    ) = (sealed(1000), next(new));
    let mut after = start.clone();
    after.layers.push(Layer {
        id,
        size,
        key,
        local: Some(local),
    });
    after.write = WriteFile {
        id: next.id,
        parent: Some(id),
        data: next.data,
        index: next.index,
    };
    after
}

#[test]
fn an_absent_record_reads_as_none_and_a_created_one_reads_back_whole_with_mode_0600() {
    let (temp, dir) = open();
    assert_eq!(dir.read(BOOT).unwrap(), None);
    dir.create(&record(2)).unwrap();
    assert_eq!(dir.read(BOOT).unwrap(), Some(record(2)));
    assert_eq!(names(&temp), [RECORD_FILE, LOCK_FILE]);
    let metadata = std::fs::metadata(temp.path().join(RECORD_FILE)).unwrap();
    assert_eq!(metadata.mode() & 0o7777, 0o600);
}

#[test]
fn a_file_that_is_not_a_record_is_an_error_and_never_none() {
    let (temp, dir) = open();
    let path = temp.path().join(RECORD_FILE);
    let whole = encode(&record(2)).unwrap();
    for length in 0..whole.len() {
        std::fs::write(&path, &whole[..length]).unwrap();
        assert_eq!(malformed_as(dir.read(BOOT)), Malformed::Cut, "{length}");
    }
    std::fs::write(&path, b"not a record").unwrap();
    assert_eq!(malformed_as(dir.read(BOOT)), Malformed::Parse);
    // At the size limit the file is parsed; one byte over it, it is not.
    let mut padded = whole.clone();
    padded.resize(MAX_RECORD_BYTES, b' ');
    std::fs::write(&path, &padded).unwrap();
    assert_eq!(malformed_as(dir.read(BOOT)), Malformed::OtherBytes);
    padded.push(b' ');
    std::fs::write(&path, &padded).unwrap();
    assert_refused!(dir.read(BOOT), RecordError::TooLarge);
    std::fs::remove_file(&path).unwrap();
    std::fs::write(temp.path().join("elsewhere"), &whole).unwrap();
    symlink("elsewhere", &path).unwrap();
    assert_refused!(dir.read(BOOT), RecordError::NotAFile(RECORD_FILE));
    std::fs::remove_file(&path).unwrap();
    std::fs::create_dir(&path).unwrap();
    assert_refused!(dir.read(BOOT), RecordError::NotAFile(RECORD_FILE));
}

#[test]
fn a_record_of_another_boot_is_refused_by_read() {
    let (_temp, dir) = with(&record(1));
    assert_refused!(dir.read("boot-b"), RecordError::OtherBoot);
}

#[test]
fn a_change_that_stopped_before_its_rename_leaves_the_old_record_and_the_next_one_runs() {
    let start = record(1);
    let mut raised = start.clone();
    raised.list_version = 8;
    // What a raise leaves at the pending name when it stops in the write,
    // and when it stops after the sync and before the rename.
    for pending in [b"half a record".to_vec(), encode(&raised).unwrap()] {
        let (temp, dir) = with(&start);
        std::fs::write(temp.path().join(PENDING_FILE), pending).unwrap();
        assert_eq!(dir.read(BOOT).unwrap(), Some(start.clone()));
        dir.set_list_version(&start.identity(), 8).unwrap();
        assert_eq!(dir.read(BOOT).unwrap(), Some(raised.clone()));
        assert_eq!(names(&temp), [RECORD_FILE, LOCK_FILE]);
    }
}

#[test]
fn set_list_version_raises_the_version_in_every_phase_and_changes_no_other_field() {
    let failed = Phase::Failed(FailReason::NotOurs);
    for phase in [Phase::Starting, Phase::Serving, Phase::Stopping, failed] {
        let mut start = record(2);
        start.phase = phase;
        let (_temp, dir) = with(&start);
        for version in [4, u64::MAX] {
            dir.set_list_version(&start.identity(), version).unwrap();
            let mut raised = dir.read(BOOT).unwrap().unwrap();
            assert_eq!(raised.list_version, version);
            // Every other field is as it was.
            raised.list_version = start.list_version;
            assert_eq!(raised, start);
        }
    }
}

#[test]
fn set_list_version_writes_nothing_for_the_same_version_and_refuses_a_lower_one() {
    let start = record(1);
    let (temp, dir) = with(&start);
    let before = file(&temp);
    dir.set_list_version(&start.identity(), start.list_version)
        .unwrap();
    for lower in [2, 0] {
        let refused = dir.set_list_version(&start.identity(), lower);
        let both = RecordError::ListVersionLower {
            stored: 3,
            asked: lower,
        };
        assert_eq!(refused.unwrap_err().to_string(), both.to_string());
    }
    assert_eq!(file(&temp), before);
    assert!(lock_is_free(&dir));
}

#[test]
fn create_is_ok_again_for_the_same_record_and_refused_for_any_other_file() {
    let (temp, dir) = with(&record(1));
    let before = file(&temp);
    dir.create(&record(1)).unwrap();
    let (mut other_counter, mut other_holder) = (record(1), record(1));
    other_counter.node_counter = 6;
    other_holder.holder = "holder-b".into();
    for other in [other_counter, other_holder] {
        assert_refused!(dir.create(&other), RecordError::Exists);
        assert_eq!(file(&temp), before);
    }
    std::fs::write(temp.path().join(RECORD_FILE), b"").unwrap();
    assert_refused!(dir.create(&record(1)), RecordError::Exists);
    assert_eq!(file(&temp).0, b"");
}

#[test]
fn a_record_that_breaks_a_rule_is_not_written() {
    let (temp, dir) = open();
    let mut unnamed = record(1);
    unnamed.volume_id.clear();
    assert_refused!(dir.create(&unnamed), RecordError::Invalid(Check::VolumeId));
    assert_eq!(names(&temp), [""; 0]);
}

#[test]
fn the_largest_record_that_passes_the_check_is_written_under_the_file_limit() {
    // No record that passes the check has a larger file. Each text is at
    // its limit in a character that takes two bytes in the file, and no
    // character takes more. Each number is at its longest. Each value that
    // may be absent is there, and the phase has the longest spelling.
    let grown = |bytes: usize| "\"".repeat(bytes);
    // The last 16 characters make each name another one.
    let name = |number: usize| {
        let last = (0..16).map(|bit| if number >> bit & 1 == 0 { '"' } else { '\\' });
        grown(MAX_NAME_BYTES - 16).chars().chain(last).collect()
    };
    let mut largest = record(MAX_LAYERS as u128);
    largest.boot_id = grown(MAX_ID_BYTES);
    largest.volume_id = grown(MAX_ID_BYTES);
    largest.holder = grown(MAX_ID_BYTES);
    largest.bind_counter = u64::MAX;
    largest.list_version = u64::MAX;
    largest.node_counter = u64::MAX;
    for (number, layer) in largest.layers.iter_mut().enumerate() {
        layer.size = u64::MAX;
        layer.key = Some(grown(MAX_TEXT_BYTES));
        let local = layer.local.as_mut().unwrap();
        local.file = name(number);
        assert!(local.digest.is_some());
    }
    assert!(largest.write.parent.is_some());
    largest.write.data = name(MAX_LAYERS);
    largest.write.index = name(MAX_LAYERS + 1);
    largest.device_id = u32::MAX;
    largest.owner_tag = u64::MAX;
    largest.phase = Phase::Failed(FailReason::TriesUsedUp);
    largest.recoveries = vec![u64::MAX; MAX_RECOVERIES];
    assert_eq!(largest.check(), Ok(()));
    let (temp, dir) = with(&largest);
    let length = file(&temp).0.len();
    assert!(length < MAX_RECORD_BYTES, "{length}");
    assert_eq!(dir.read(&largest.boot_id).unwrap(), Some(largest));
}

#[test]
fn a_digest_is_64_lower_case_hex_characters_for_the_check_and_for_a_read() {
    let (temp, dir) = open();
    let mut with = record(1);
    let mut both = |text: &str| {
        with.layers[0].local.as_mut().unwrap().digest = Some(text.into());
        // The file holds the digest as the crate would write it.
        std::fs::write(temp.path().join(RECORD_FILE), to_bytes(&with).unwrap()).unwrap();
        (with.check(), dir.read(BOOT), with.clone())
    };
    let good = "0123456789abcdef".repeat(4);
    let (check, read, record) = both(&good);
    assert_eq!(check, Ok(()));
    assert_eq!(read.unwrap(), Some(record));
    let mut bad = vec![
        String::new(),
        good.strip_suffix('f').unwrap().to_owned(),
        format!("{good}0"),
        good.to_uppercase(),
        // 64 bytes in 63 characters, and 64 characters in 65 bytes.
        good.replacen("01", "é", 1),
        good.replacen('0', "é", 1),
    ];
    for other in "ABCDEFg /:`".chars() {
        bad.push(good.replacen('0', &other.to_string(), 1));
    }
    for text in bad {
        let (check, read, _) = both(&text);
        assert_eq!(check, Err(Check::Digest), "{text:?}");
        assert_refused!(read, RecordError::Invalid(Check::Digest), text);
    }
}

#[test]
fn a_change_under_another_identity_is_refused_and_writes_nothing() {
    type Verb = fn(&RecordDir, &Identity<'_>) -> Result<(), RecordError>;
    let verbs: [Verb; 5] = [
        |dir, identity| dir.set_phase(identity, Phase::Serving),
        |dir, identity| dir.set_list_version(identity, 9),
        |dir, identity| dir.note_recovery(identity, 5).map(drop),
        |dir, identity| dir.seal(identity, id(1000), sealed(1000), next(1001)),
        |dir, identity| dir.remove(identity),
    ];
    let start = record(1);
    let (temp, dir) = with(&start);
    let before = file(&temp);
    let mut others = [start.identity(); 3];
    others[0].volume_id = "volume-b";
    others[1].bind_counter += 1;
    others[2].owner_tag += 1;
    for verb in verbs {
        assert_refused!(verb(&dir, &others[0]), RecordError::OtherVolume);
        assert_refused!(verb(&dir, &others[1]), RecordError::OtherBind);
        assert_refused!(verb(&dir, &others[2]), RecordError::OtherOwner);
        assert_eq!(file(&temp), before);
        assert!(lock_is_free(&dir));
    }
}

#[test]
fn a_phase_moves_forward_only_and_a_failed_one_never() {
    let [tries, not_ours] = [FailReason::TriesUsedUp, FailReason::NotOurs].map(Phase::Failed);
    let phases = [
        Phase::Starting,
        Phase::Serving,
        Phase::Stopping,
        tries,
        not_ours,
    ];
    // For each phase, the places in `phases` that it can move to.
    let forward: [&[usize]; 5] = [&[1, 2, 3, 4], &[2, 3, 4], &[3, 4], &[], &[]];
    for (from_place, from) in phases.into_iter().enumerate() {
        for (to_place, to) in phases.into_iter().enumerate() {
            let mut start = record(1);
            start.phase = from;
            let (temp, dir) = with(&start);
            let before = file(&temp);
            let moved = dir.set_phase(&start.identity(), to);
            if forward[from_place].contains(&to_place) {
                moved.unwrap();
                start.phase = to;
                assert_eq!(dir.read(BOOT).unwrap(), Some(start));
                continue;
            }
            if from == to {
                moved.unwrap();
            } else {
                let refused = RecordError::PhaseMove { from, to };
                assert_eq!(moved.unwrap_err().to_string(), refused.to_string());
            }
            assert_eq!(file(&temp), before, "{from:?} to {to:?}");
        }
    }
}

#[test]
fn note_recovery_keeps_the_last_16_times_oldest_first() {
    let mut start = record(1);
    start.recoveries.clear();
    let (_temp, dir) = with(&start);
    for at in 1..=20_u64 {
        let kept = dir.note_recovery(&start.identity(), at).unwrap();
        let oldest = at.saturating_sub(15).max(1);
        assert_eq!(kept, (oldest..=at).collect::<Vec<_>>());
    }
    start.recoveries = (5..=20).collect();
    assert_eq!(dir.read(BOOT).unwrap(), Some(start));
}

#[test]
fn a_seal_makes_the_write_file_the_last_layer_and_a_repeat_writes_nothing() {
    let start = record(1);
    let (temp, dir) = with(&start);
    let seal = |sealed| dir.seal(&start.identity(), id(1000), sealed, next(1001));
    seal(sealed(1000)).unwrap();
    assert_eq!(dir.read(BOOT).unwrap(), Some(after_seal(&start, 1001)));
    let before = file(&temp);
    seal(sealed(1000)).unwrap();
    // A seal that differs in one value from the one that the record shows
    // is no repeat.
    let mut other = sealed(1000);
    other.size += 1;
    assert_refused!(seal(other), RecordError::NotTheWriteFile);
    assert_eq!(file(&temp), before);
}

#[test]
fn a_seal_that_does_not_fit_the_record_is_refused_and_writes_nothing() {
    let start = record(1);
    let (temp, dir) = with(&start);
    let before = file(&temp);
    let seal =
        |expected, layer, next| dir.seal(&start.identity(), id(expected), sealed(layer), next);
    assert_refused!(seal(999, 999, next(1001)), RecordError::NotTheWriteFile);
    assert_refused!(seal(1000, 999, next(1001)), RecordError::SealedLayerId);
    let mut taken = next(1001);
    taken.data = "layer-1".into();
    assert_refused!(
        seal(1000, 1000, taken),
        RecordError::Invalid(Check::NameRepeated)
    );
    assert_eq!(file(&temp), before);
    assert!(lock_is_free(&dir));

    let full = record(MAX_LAYERS as u128);
    let (temp, dir) = with(&full);
    let before = file(&temp);
    let refused = dir.seal(&full.identity(), id(1000), sealed(1000), next(1001));
    assert_refused!(refused, RecordError::LayersFull);
    assert_eq!(file(&temp), before);
}

#[test]
fn of_two_seals_from_one_state_exactly_one_wins_and_the_record_is_its_whole() {
    for _round in 0..20 {
        let start = record(1);
        let (_temp, dir) = with(&start);
        let (dir, start, barrier) = (&dir, &start, &Barrier::new(2));
        let results = thread::scope(|scope| {
            let seals = [1001, 1002].map(|new| {
                scope.spawn(move || {
                    barrier.wait();
                    dir.seal(&start.identity(), id(1000), sealed(1000), next(new))
                })
            });
            seals.map(|seal| seal.join().unwrap())
        });
        let winner = match results {
            [Ok(()), Err(RecordError::NotTheWriteFile)] => 1001,
            [Err(RecordError::NotTheWriteFile), Ok(())] => 1002,
            other => panic!("{other:?}"),
        };
        assert_eq!(dir.read(BOOT).unwrap(), Some(after_seal(start, winner)));
    }
}

#[test]
fn no_recovery_time_is_lost_when_many_threads_note_one_each() {
    let mut start = record(1);
    start.recoveries.clear();
    let (_temp, dir) = with(&start);
    let (dir, start) = (&dir, &start);
    thread::scope(|scope| {
        for at in 0..MAX_RECOVERIES as u64 {
            scope.spawn(move || dir.note_recovery(&start.identity(), at).unwrap());
        }
    });
    let mut kept = dir.read(BOOT).unwrap().unwrap().recoveries;
    kept.sort_unstable();
    assert_eq!(kept, (0..MAX_RECOVERIES as u64).collect::<Vec<_>>());
}

#[test]
fn a_change_waits_for_the_lock_and_a_read_does_not() {
    let start = record(1);
    let (_temp, dir) = with(&start);
    let dir = Arc::new(dir);
    let held = dir.lock().unwrap();
    let (changes, identity) = (Arc::clone(&dir), start.clone());
    let is_done = started(move || changes.set_phase(&identity.identity(), Phase::Serving));
    let waited = is_done.recv_timeout(Duration::from_millis(200));
    assert!(
        matches!(waited, Err(mpsc::RecvTimeoutError::Timeout)),
        "{waited:?}"
    );
    let reads = Arc::clone(&dir);
    let read = started(move || reads.read(BOOT)).recv_timeout(CAP);
    assert_eq!(read.expect("a read waited").unwrap(), Some(start));
    drop(held);
    let done = is_done.recv_timeout(CAP);
    done.expect("the change did not end").unwrap();
    assert_eq!(dir.read(BOOT).unwrap().unwrap().phase, Phase::Serving);
}

#[test]
fn the_lock_is_free_after_a_change_that_panics() {
    let start = record(1);
    let (_temp, dir) = with(&start);
    let change = || dir.change(&start.identity(), |_| panic!("the step panics"));
    catch_unwind(AssertUnwindSafe(change)).unwrap_err();
    assert!(lock_is_free(&dir));
    dir.set_phase(&start.identity(), Phase::Serving).unwrap();
}

#[test]
fn remove_takes_the_record_and_a_pending_file_and_nothing_else() {
    let start = record(1);
    let (temp, dir) = with(&start);
    for name in [PENDING_FILE, "job.json", "layer-1"] {
        std::fs::write(temp.path().join(name), b"kept or not").unwrap();
    }
    dir.remove(&start.identity()).unwrap();
    assert_eq!(dir.read(BOOT).unwrap(), None);
    assert_eq!(names(&temp), ["job.json", "layer-1", LOCK_FILE]);
    assert_eq!(
        std::fs::read(temp.path().join("job.json")).unwrap(),
        b"kept or not"
    );
}

#[test]
fn remove_is_ok_again_when_the_record_is_gone_and_no_change_finds_one() {
    let start = record(1);
    let (temp, dir) = with(&start);
    dir.remove(&start.identity()).unwrap();
    dir.remove(&start.identity()).unwrap();
    assert_eq!(names(&temp), [LOCK_FILE]);
    let refused = dir.set_phase(&start.identity(), Phase::Serving);
    assert_refused!(refused, RecordError::NoRecord);
    // A file whose identity cannot be read stays.
    std::fs::write(temp.path().join(RECORD_FILE), b"{}").unwrap();
    assert_eq!(
        malformed_as(dir.remove(&start.identity()).map(|()| None)),
        Malformed::Parse
    );
    assert_eq!(file(&temp).0, b"{}");
}

#[test]
fn remove_syncs_the_directory_with_a_record_there_and_with_none() {
    let start = record(1);
    let (temp, dir) = with(&start);
    // The write of a new record syncs in `write_at_with`, not here.
    assert!(SYNCED.take().is_empty());
    dir.remove(&start.identity()).unwrap();
    assert_eq!(SYNCED.take(), [place(&temp)]);
    dir.remove(&start.identity()).unwrap();
    assert_eq!(SYNCED.take(), [place(&temp)]);
}

#[test]
fn a_repeat_of_create_set_phase_set_list_version_and_seal_syncs_the_directory() {
    type Repeat = fn(&RecordDir, &Record) -> Result<(), RecordError>;
    let repeats: [Repeat; 4] = [
        |dir, record| dir.create(record),
        |dir, record| dir.set_phase(&record.identity(), record.phase),
        |dir, record| dir.set_list_version(&record.identity(), record.list_version),
        |dir, record| dir.seal(&record.identity(), id(1000), sealed(1000), next(2000)),
    ];
    let start = after_seal(&record(1), 2000);
    let (temp, dir) = with(&start);
    let before = file(&temp);
    for (verb, repeat) in repeats.into_iter().enumerate() {
        assert!(SYNCED.take().is_empty(), "{verb}");
        repeat(&dir, &start).unwrap();
        assert_eq!(SYNCED.take(), [place(&temp)], "{verb}");
        assert_eq!(file(&temp), before, "{verb}");
    }
}

#[test]
fn a_directory_sync_that_fails_is_an_io_error_of_a_repeat_and_of_remove() {
    let start = record(1);
    let (temp, dir) = with(&start);
    let before = file(&temp);
    // A repeat: the record is as it was.
    FAIL_NEXT_DIRECTORY_SYNC.set(true);
    assert_refused!(dir.create(&start), RecordError::Io(_));
    FAIL_NEXT_DIRECTORY_SYNC.set(true);
    let repeat = dir.set_phase(&start.identity(), start.phase);
    assert_refused!(repeat, RecordError::Io(_));
    assert_eq!(file(&temp), before);
    assert!(lock_is_free(&dir));
    // A remove: the record is gone before the sync, and a repeat syncs.
    FAIL_NEXT_DIRECTORY_SYNC.set(true);
    assert_refused!(dir.remove(&start.identity()), RecordError::Io(_));
    assert_eq!(names(&temp), [LOCK_FILE]);
    FAIL_NEXT_DIRECTORY_SYNC.set(true);
    assert_refused!(dir.remove(&start.identity()), RecordError::Io(_));
    assert!(SYNCED.take().is_empty());
    dir.remove(&start.identity()).unwrap();
    assert_eq!(SYNCED.take(), [place(&temp)]);
}

#[test]
fn note_recovery_with_the_time_of_the_last_recovery_adds_nothing() {
    let mut start = record(1);
    start.recoveries.clear();
    let (temp, dir) = with(&start);
    assert_eq!(dir.note_recovery(&start.identity(), 5).unwrap(), [5]);
    // A second call with the same time writes nothing and syncs.
    let before = file(&temp);
    SYNCED.take();
    assert_eq!(dir.note_recovery(&start.identity(), 5).unwrap(), [5]);
    assert_eq!(file(&temp), before);
    assert_eq!(SYNCED.take(), [place(&temp)]);
    // Only the last time counts: an earlier one is added again.
    assert_eq!(dir.note_recovery(&start.identity(), 6).unwrap(), [5, 6]);
    assert_eq!(dir.note_recovery(&start.identity(), 5).unwrap(), [5, 6, 5]);
}

#[test]
fn a_note_recovery_whose_directory_sync_failed_is_repeated_and_kept_once() {
    let mut start = record(1);
    start.recoveries.clear();
    let (_temp, dir) = with(&start);
    // The directory sync of the first call fails. The new record is in
    // place already, and the caller calls again.
    FAIL_NEXT_DIRECTORY_SYNC.set(true);
    assert_refused!(
        dir.note_recovery(&start.identity(), 5),
        RecordError::Store(_)
    );
    assert_eq!(dir.read(BOOT).unwrap().unwrap().recoveries, [5]);
    assert_eq!(dir.note_recovery(&start.identity(), 5).unwrap(), [5]);
}

// No mode stops root, so as root this test is skipped, with a line that
// says so.
#[test]
fn a_change_that_cannot_make_its_pending_file_is_a_store_error_and_the_record_stays() {
    if !pplx_space_test_env::unprivileged_or_skip("be refused a new name in a directory") {
        return;
    }
    let start = record(1);
    let (temp, dir) = with(&start);
    let before = file(&temp);
    let set_mode = |mode| std::fs::set_permissions(temp.path(), Permissions::from_mode(mode));
    // Without its write bit the directory takes no new name.
    set_mode(0o500).unwrap();
    let stopped = std::fs::write(temp.path().join("probe"), b"").is_err();
    let refused = dir.set_phase(&start.identity(), Phase::Serving);
    set_mode(0o700).unwrap();
    assert!(stopped, "the mode did not stop a new name in the directory");
    assert_refused!(refused, RecordError::Store(_));
    assert_eq!(file(&temp), before);
    assert_eq!(names(&temp), [RECORD_FILE, LOCK_FILE]);
}

#[test]
fn a_symlink_or_a_directory_at_a_name_of_the_crate_is_refused_and_stays() {
    let start = record(1);
    for name in [RECORD_FILE, PENDING_FILE, LOCK_FILE] {
        for directory in [false, true] {
            let (temp, dir) = open();
            let (target, entry) = (temp.path().join("target"), temp.path().join(name));
            std::fs::write(&target, b"the target").unwrap();
            if directory {
                std::fs::create_dir(&entry).unwrap();
            } else {
                symlink("target", &entry).unwrap();
            }
            let case = (name, directory);
            assert_refused!(dir.create(&start), RecordError::NotAFile(at) if at == name, case);
            if name != LOCK_FILE {
                let refused = dir.remove(&start.identity());
                assert_refused!(refused, RecordError::NotAFile(at) if at == name, case);
            }
            assert_eq!(std::fs::read(&target).unwrap(), b"the target");
            let kind = std::fs::symlink_metadata(&entry).unwrap().file_type();
            assert_eq!(
                (kind.is_dir(), kind.is_symlink()),
                (directory, !directory),
                "{case:?}"
            );
        }
    }
}

#[test]
fn open_takes_a_directory_only_and_follows_no_symlink_to_one() {
    let temp = tempfile::tempdir().unwrap();
    let real = temp.path().join("real");
    std::fs::create_dir(&real).unwrap();
    std::fs::write(temp.path().join("file"), b"").unwrap();
    symlink(&real, temp.path().join("link")).unwrap();
    RecordDir::open(&temp.path().join("real/")).unwrap();
    for absent in ["absent", "absent/below"] {
        let refused = RecordDir::open(&temp.path().join(absent));
        assert_refused!(refused, RecordError::NoDirectory, absent);
    }
    for other in ["file", "file/below", "link", "link/", "link/."] {
        let refused = RecordDir::open(&temp.path().join(other));
        assert_refused!(refused, RecordError::NotADirectory, other);
    }
    // A change in a directory that was removed after the open finds none.
    let dir = RecordDir::open(&real).unwrap();
    std::fs::remove_dir(&real).unwrap();
    assert_refused!(dir.create(&record(1)), RecordError::NoDirectory);
}

#[test]
fn every_descriptor_that_the_crate_opens_is_closed_on_exec() {
    let (_temp, dir) = with(&record(1));
    let record_file = dir.open_own(RECORD_FILE, OFlag::O_RDONLY).unwrap().unwrap();
    let lock = dir.lock().unwrap();
    for file in [&dir.dir, &record_file, &lock] {
        let flags = FdFlag::from_bits_retain(fcntl(file, FcntlArg::F_GETFD).unwrap());
        assert!(flags.contains(FdFlag::FD_CLOEXEC));
    }
}

#[test]
fn a_caller_with_a_lower_bind_counter_or_owner_tag_is_refused() {
    let start = record(1);
    let (temp, dir) = with(&start);
    let before = file(&temp);
    let mut older = start.identity();
    older.bind_counter -= 1;
    let mut lower = start.identity();
    lower.owner_tag -= 1;
    let refused = dir.set_phase(&older, Phase::Serving);
    assert_refused!(refused, RecordError::OtherBind);
    assert_refused!(dir.remove(&older), RecordError::OtherBind);
    let refused = dir.set_phase(&lower, Phase::Serving);
    assert_refused!(refused, RecordError::OtherOwner);
    assert_refused!(dir.remove(&lower), RecordError::OtherOwner);
    assert_eq!(file(&temp), before);
}

#[test]
fn a_seal_keeps_the_key_of_the_sealed_layer() {
    let start = record(1);
    let (_temp, dir) = with(&start);
    let mut layer = sealed(1000);
    layer.key = Some("layers/1000".into());
    dir.seal(&start.identity(), id(1000), layer, next(1001))
        .unwrap();
    let there = dir.read(BOOT).unwrap().unwrap();
    let last = there.layers.last().unwrap();
    assert_eq!(last.key.as_deref(), Some("layers/1000"));
}

#[test]
fn of_creates_at_once_exactly_one_wins_and_its_record_stays() {
    for _round in 0..10 {
        let (_temp, dir) = open();
        let dir = &dir;
        let winners: Vec<u64> = thread::scope(|scope| {
            let creates: Vec<_> = (0..8_u64)
                .map(|node| {
                    scope.spawn(move || {
                        let mut mine = record(1);
                        mine.node_counter = node;
                        dir.create(&mine).is_ok().then_some(node)
                    })
                })
                .collect();
            creates
                .into_iter()
                .filter_map(|create| create.join().unwrap())
                .collect()
        });
        assert_eq!(winners.len(), 1, "{winners:?}");
        let there = dir.read(BOOT).unwrap().unwrap();
        assert_eq!(there.node_counter, winners[0]);
    }
}

// A change that ran beside the remove would rename its record into place
// after the remove unlinked the old one.
#[test]
fn a_record_that_was_removed_beside_changes_does_not_come_back() {
    let start = record(1);
    for round in 0..100 {
        let (_temp, dir) = with(&start);
        let (dir, start, begin) = (&dir, &start, &Barrier::new(5));
        thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(move || {
                    begin.wait();
                    for at in 0..200 {
                        if dir.note_recovery(&start.identity(), at).is_err() {
                            break;
                        }
                    }
                });
            }
            begin.wait();
            dir.remove(&start.identity()).unwrap();
        });
        assert_eq!(dir.read(BOOT).unwrap(), None, "round {round}");
    }
}

/// The directory of `temp` through a descriptor that finds names and cannot
/// be synced: `fsync` on an `O_PATH` descriptor fails with `EBADF`.
fn cannot_sync(temp: &TempDir) -> RecordDir {
    let flags = OFlag::O_PATH | OFlag::O_DIRECTORY | OFlag::O_CLOEXEC;
    let dir = nix::fcntl::open(temp.path(), flags, Mode::empty()).unwrap();
    RecordDir { dir: dir.into() }
}

#[test]
fn a_write_whose_real_directory_sync_fails_is_a_store_error() {
    let temp = tempfile::tempdir().unwrap();
    let refused = cannot_sync(&temp).create(&record(1));
    assert_refused!(
        refused,
        RecordError::Store(AtomicWriteError::SyncDirectory(_))
    );
}

#[test]
fn a_repeat_and_a_remove_whose_real_directory_sync_fails_are_io_errors() {
    let start = record(1);
    let (temp, _dir) = with(&start);
    let dir = cannot_sync(&temp);
    assert_refused!(dir.create(&start), RecordError::Io(_));
    assert_refused!(dir.remove(&start.identity()), RecordError::Io(_));
}

#[test]
fn a_remove_whose_unlink_fails_is_an_io_error_and_the_record_stays() {
    if !pplx_space_test_env::unprivileged_or_skip("be refused an unlink in a directory") {
        return;
    }
    let start = record(1);
    let (temp, dir) = with(&start);
    let before = file(&temp);
    let set_mode = |mode| std::fs::set_permissions(temp.path(), Permissions::from_mode(mode));
    set_mode(0o500).unwrap();
    let refused = dir.remove(&start.identity());
    set_mode(0o700).unwrap();
    assert_refused!(refused, RecordError::Io(_));
    assert_eq!(file(&temp), before);
}

/// One call of the crate, as a test makes it on a directory of `record(1)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Call {
    Read,
    Create,
    SetPhase,
    SetListVersion,
    NoteRecovery,
    Seal,
    Remove,
}

const CALLS: [Call; 7] = [
    Call::Read,
    Call::Create,
    Call::SetPhase,
    Call::SetListVersion,
    Call::NoteRecovery,
    Call::Seal,
    Call::Remove,
];

/// The four calls that go through `change`.
const CHANGES: [Call; 4] = [
    Call::SetPhase,
    Call::SetListVersion,
    Call::NoteRecovery,
    Call::Seal,
];

impl Call {
    /// Makes the call: a create of `record(1)`, or a change that has work to
    /// do on `record(1)`.
    fn run(self, dir: &RecordDir, identity: &Identity<'_>) -> Result<(), RecordError> {
        match self {
            Self::Read => dir.read(BOOT).map(drop),
            Self::Create => dir.create(&record(1)),
            Self::SetPhase => dir.set_phase(identity, Phase::Serving),
            Self::SetListVersion => dir.set_list_version(identity, 9),
            Self::NoteRecovery => dir.note_recovery(identity, 5).map(drop),
            Self::Seal => dir.seal(identity, id(1000), sealed(1000), next(1001)),
            Self::Remove => dir.remove(identity),
        }
    }
}

/// How a call ended, in a form that two tests can compare.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Outcome {
    Done,
    NoRecord,
    NotAFile(&'static str),
    Other(String),
    /// The call did not end in [`CAP`].
    Hung,
}

fn outcome(result: Option<Result<(), RecordError>>) -> Outcome {
    match result {
        None => Outcome::Hung,
        Some(Ok(())) => Outcome::Done,
        Some(Err(RecordError::NoRecord)) => Outcome::NoRecord,
        Some(Err(RecordError::NotAFile(name))) => Outcome::NotAFile(name),
        Some(Err(other)) => Outcome::Other(format!("{other:?}")),
    }
}

fn in_time(dir: &Arc<RecordDir>, call: Call) -> Outcome {
    let dir = Arc::clone(dir);
    let is_done = started(move || {
        let start = record(1);
        call.run(&dir, &start.identity())
    });
    outcome(is_done.recv_timeout(CAP).ok())
}

/// What a test puts at a name of the crate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    SymlinkToAFile,
    DanglingSymlink,
    Directory,
    Fifo,
}

fn put(temp: &TempDir, name: &str, kind: Kind) {
    let entry = temp.path().join(name);
    let mode = Mode::from_bits_truncate(0o600);
    match kind {
        Kind::SymlinkToAFile => {
            std::fs::write(temp.path().join("target"), b"the target").unwrap();
            symlink("target", &entry).unwrap();
        }
        Kind::DanglingSymlink => symlink("absent", &entry).unwrap(),
        Kind::Directory => std::fs::create_dir(&entry).unwrap(),
        Kind::Fifo => mknod(entry.as_path(), SFlag::S_IFIFO, mode, 0).unwrap(),
    }
}

fn expected(name: &str, with_record: bool, call: Call, refusal: &Outcome) -> Outcome {
    let refusal = refusal.clone();
    if name == RECORD_FILE {
        // Every call opens the record's name first.
        return refusal;
    }
    if call == Call::Read {
        // A read opens the record's name only.
        return Outcome::Done;
    }
    if name == LOCK_FILE {
        return refusal;
    }
    // The pending name is opened by a write and by a remove only.
    match (call, with_record) {
        (Call::Remove, _) | (Call::Create, false) => refusal,
        // The same record is there: the create is a repeat and writes nothing.
        (Call::Create, true) => Outcome::Done,
        (_, true) => refusal,
        (_, false) => Outcome::NoRecord,
    }
}

/// time as [`expected`] says, and the thing and the record must stay.
fn every_call_with_a_strange_thing(kinds: &[Kind]) {
    let start = record(1);
    for name in [RECORD_FILE, PENDING_FILE, LOCK_FILE] {
        for &kind in kinds {
            for with_record in [false, true] {
                let (temp, dir) = if with_record { with(&start) } else { open() };
                if name == RECORD_FILE && with_record {
                    // The thing takes the record's place.
                    continue;
                }
                if name == LOCK_FILE && with_record {
                    std::fs::remove_file(temp.path().join(LOCK_FILE)).unwrap();
                }
                put(&temp, name, kind);
                let thing = inode(&temp, name);
                let dir = Arc::new(dir);
                for call in CALLS {
                    let case = (name, kind, with_record, call);
                    let wanted = expected(name, with_record, call, &Outcome::NotAFile(name));
                    assert_eq!(in_time(&dir, call), wanted, "{case:?}");
                }
                let case = (name, kind, with_record);
                assert_eq!(inode(&temp, name), thing, "{case:?}");
                if name != LOCK_FILE && temp.path().join(LOCK_FILE).exists() {
                    assert!(lock_is_free(&dir), "{case:?}");
                }
                if with_record && name != RECORD_FILE {
                    let there = decode(&file(&temp).0).unwrap();
                    assert_eq!(there, start, "{case:?}");
                }
            }
        }
    }
}

#[test]
fn a_symlink_a_directory_or_a_fifo_at_a_name_of_the_crate_is_refused_by_every_call_in_time() {
    let kinds = [
        Kind::SymlinkToAFile,
        Kind::DanglingSymlink,
        Kind::Directory,
        Kind::Fifo,
    ];
    every_call_with_a_strange_thing(&kinds);
}

#[test]
fn a_lock_file_that_was_left_is_used_as_it_is_and_no_call_makes_another() {
    let start = record(1);
    let (temp, dir) = open();
    std::fs::write(temp.path().join(LOCK_FILE), b"left by a stopped process").unwrap();
    let before = file_at(&temp, LOCK_FILE);
    dir.create(&start).unwrap();
    for call in CHANGES {
        call.run(&dir, &start.identity()).unwrap();
    }
    dir.remove(&start.identity()).unwrap();
    dir.create(&start).unwrap();
    assert_eq!(file_at(&temp, LOCK_FILE), before);
    assert!(lock_is_free(&dir));

    // The lock file that the crate makes is empty, and no other user has it.
    let (temp, dir) = with(&start);
    let made = std::fs::metadata(temp.path().join(LOCK_FILE)).unwrap();
    assert_eq!((made.len(), made.mode() & 0o077), (0, 0));
    let made = made.ino();
    dir.remove(&start.identity()).unwrap();
    dir.create(&start).unwrap();
    assert_eq!(inode(&temp, LOCK_FILE), made);
}

#[test]
fn a_seal_fills_the_last_place_of_the_layers_and_the_next_one_is_refused() {
    let almost = record(MAX_LAYERS as u128 - 1);
    let (temp, dir) = with(&almost);
    let identity = almost.identity();
    let last = dir.seal(&identity, id(1000), sealed(1000), next(1001));
    assert!(last.is_ok(), "{last:?}");
    let full = dir.read(BOOT).unwrap().unwrap();
    assert_eq!(full.layers.len(), MAX_LAYERS);
    assert_eq!(full.write.parent, Some(id(1000)));
    let before = file(&temp);
    let refused = dir.seal(&identity, id(1001), sealed(1001), next(1002));
    assert_refused!(refused, RecordError::LayersFull);
    assert_eq!(file(&temp), before);
}
