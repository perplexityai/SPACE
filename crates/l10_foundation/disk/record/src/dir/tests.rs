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
use crate::{
    Check, ComingWrite, FailReason, MAX_ID_BYTES, MAX_NAME_BYTES, MAX_TEXT_BYTES, Malformed,
    decode, to_bytes,
};

const REASONS: [FailReason; 3] = [
    FailReason::TriesUsedUp,
    FailReason::NotOurs,
    FailReason::FlushFailed,
];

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

/// Moves the record to stopping and marks its last flush good, as a clean
/// stop does, and returns the record that is there then.
fn stopped_well(dir: &RecordDir, start: &Record) -> Record {
    dir.set_phase(&start.identity(), Phase::Stopping).unwrap();
    dir.set_flushed_at_stop(&start.identity()).unwrap();
    dir.read(BOOT).unwrap().unwrap()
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

/// The first two steps of a seal of the write file `from`, with `new` as the
/// coming file, on a serving record.
fn begin(dir: &RecordDir, who: &Identity<'_>, from: u128, new: u128) -> Result<(), RecordError> {
    dir.open_seal(who, id(from), &new_write(new))?;
    dir.begin_seal(who, id(from), coming(new))
}

/// A whole seal of the write file `from`, by the steps of a switch.
fn switch(dir: &RecordDir, who: &Identity<'_>, from: u128, new: u128) -> Result<(), RecordError> {
    begin(dir, who, from, new)?;
    dir.finish_seal(who, id(from), sealed(from), id(new))?;
    dir.close_seal(who, id(new))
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
    after.flushed_at_stop = false;
    after.layers.push(Layer {
        id,
        size,
        key,
        stored: false,
        object: None,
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
    let mut other_serve = record(1);
    other_serve.serve_counter += 1;
    for other in [other_counter, other_holder, other_serve] {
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
    let verbs: [Verb; 6] = [
        |dir, identity| dir.set_phase(identity, Phase::Serving),
        |dir, identity| dir.set_list_version(identity, 9),
        |dir, identity| dir.note_recovery(identity, 5).map(drop),
        |dir, identity| dir.open_seal(identity, id(1000), &new_write(1001)),
        |dir, identity| dir.remove(identity),
        |dir, identity| dir.remove_stored(identity).map(drop),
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
fn a_failed_flush_is_a_final_reason_and_moves_to_no_other() {
    let [tries, not_ours, flush] = [
        FailReason::TriesUsedUp,
        FailReason::NotOurs,
        FailReason::FlushFailed,
    ]
    .map(Phase::Failed);
    // Only a phase that has not failed moves to the failed flush.
    let before = [Phase::Starting, Phase::Serving, Phase::Stopping];
    for other in before.into_iter().chain([tries, not_ours, flush]) {
        for (from, to) in [(other, flush), (flush, other)] {
            let mut start = record(1);
            start.phase = from;
            let (temp, dir) = with(&start);
            let unchanged = file(&temp);
            let moved = dir.set_phase(&start.identity(), to);
            if to == flush && before.contains(&from) {
                moved.unwrap();
                start.phase = to;
                assert_eq!(dir.read(BOOT).unwrap(), Some(start), "{from:?} to {to:?}");
                continue;
            }
            if from == to {
                moved.unwrap();
            } else {
                let refused = RecordError::PhaseMove { from, to };
                assert_eq!(moved.unwrap_err().to_string(), refused.to_string());
            }
            assert_eq!(file(&temp), unchanged, "{from:?} to {to:?}");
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
    let (temp, dir) = with(&record(1));
    dir.set_phase(&record(1).identity(), Phase::Serving)
        .unwrap();
    let start = dir.read(BOOT).unwrap().unwrap();
    switch(&dir, &start.identity(), 1000, 1001).unwrap();
    let seal = |sealed| dir.finish_seal(&start.identity(), id(1000), sealed, id(1001));
    assert_eq!(dir.read(BOOT).unwrap(), Some(after_seal(&start, 1001)));
    let before = file(&temp);
    seal(sealed(1000)).unwrap();
    // A seal that differs in one value from the one that the record shows
    // is no repeat.
    let mut other = sealed(1000);
    other.size += 1;
    assert_refused!(seal(other), RecordError::NoSuchSeal);
    assert_eq!(file(&temp), before);
}

#[test]
fn a_failed_record_takes_no_new_seal_and_answers_a_repeat_of_an_old_one() {
    let start = record(1);
    let (temp, dir) = with(&start);
    let identity = start.identity();
    dir.set_phase(&start.identity(), Phase::Serving).unwrap();
    switch(&dir, &identity, 1000, 1001).unwrap();
    let phase = Phase::Failed(FailReason::FlushFailed);
    dir.set_phase(&identity, phase).unwrap();
    let before = file(&temp);
    let refused = begin(&dir, &identity, 1001, 1002);
    assert_refused!(refused, RecordError::VolumeFailed(FailReason::FlushFailed));
    dir.finish_seal(&identity, id(1000), sealed(1000), id(1001))
        .unwrap();
    assert_eq!(file(&temp), before);
}

#[test]
fn a_seal_that_does_not_fit_the_record_is_refused_and_writes_nothing() {
    let (temp, dir) = with(&record(1));
    dir.set_phase(&record(1).identity(), Phase::Serving)
        .unwrap();
    let start = dir.read(BOOT).unwrap().unwrap();
    let who = start.identity();
    let before = file(&temp);
    let open = |expected, next: &NewWrite| dir.open_seal(&who, id(expected), next);
    assert_refused!(open(999, &new_write(1001)), RecordError::NotTheWriteFile);
    let mut taken = new_write(1001);
    taken.data = "layer-1".into();
    assert_refused!(open(1000, &taken), RecordError::UsedAgain);
    assert_eq!(file(&temp), before);
    begin(&dir, &who, 1000, 1001).unwrap();
    let before = file(&temp);
    let refused = dir.finish_seal(&who, id(1000), sealed(999), id(1001));
    assert_refused!(refused, RecordError::SealedLayerId);
    assert_eq!(file(&temp), before);
    assert!(lock_is_free(&dir));

    let (temp, dir) = with(&record(MAX_LAYERS as u128));
    let full = record(MAX_LAYERS as u128);
    dir.set_phase(&full.identity(), Phase::Serving).unwrap();
    let before = file(&temp);
    let refused = dir.open_seal(&full.identity(), id(1000), &new_write(1001));
    assert_refused!(refused, RecordError::LayersFull);
    assert_eq!(file(&temp), before);
}

#[test]
fn the_device_id_is_changed_only_while_the_record_is_starting() {
    let start = record(1);
    let (temp, dir) = with(&start);
    dir.set_device_id(&start.identity(), 9).unwrap();
    assert_eq!(dir.read(BOOT).unwrap().unwrap().device_id, 9);
    dir.set_phase(&start.identity(), Phase::Serving).unwrap();
    let before = file(&temp);
    let refused = dir.set_device_id(&start.identity(), 10);
    assert_refused!(refused, RecordError::PhaseMove { .. });
    assert_eq!(file(&temp), before);
}

#[test]
fn a_stopped_write_file_whose_last_flush_is_not_known_to_be_good_is_never_sealed() {
    let start = record(1);
    let (temp, dir) = with(&start);
    let identity = start.identity();
    let finish = || dir.finish_seal(&identity, id(1000), sealed(1000), id(1001));
    // Only a stopping record takes the mark, so no record that a program is
    // started for has it.
    for phase in [Phase::Starting, Phase::Serving] {
        dir.set_phase(&start.identity(), phase).unwrap();
        let marked = dir.set_flushed_at_stop(&start.identity());
        assert_refused!(marked, RecordError::Invalid(Check::FlushPhase), phase);
    }
    dir.set_phase(&start.identity(), Phase::Serving).unwrap();
    begin(&dir, &identity, 1000, 1001).unwrap();
    dir.set_phase(&start.identity(), Phase::Stopping).unwrap();
    let before = file(&temp);
    assert_refused!(finish(), RecordError::NotFlushed);
    assert_eq!(file(&temp), before);
    stopped_well(&dir, &start);
    finish().unwrap();
    dir.close_seal(&identity, id(1001)).unwrap();
    // The mark was of the write file that is a layer now.
    assert!(!dir.read(BOOT).unwrap().unwrap().flushed_at_stop);
    // A volume that fails loses it.
    stopped_well(&dir, &start);
    let failed = Phase::Failed(FailReason::FlushFailed);
    dir.set_phase(&start.identity(), failed).unwrap();
    assert!(!dir.read(BOOT).unwrap().unwrap().flushed_at_stop);
}

#[test]
fn a_serving_write_file_takes_a_seal_with_no_mark() {
    let start = record(1);
    let (_temp, dir) = with(&start);
    dir.set_phase(&start.identity(), Phase::Serving).unwrap();
    let identity = start.identity();
    switch(&dir, &identity, 1000, 1001).unwrap();
}

#[test]
fn a_new_attach_never_has_the_mark_of_the_stop_before_it() {
    let (temp, dir, old) = rested(2);
    dir.set_flushed_at_stop(&old.identity()).unwrap();
    let old = dir.read(BOOT).unwrap().unwrap();
    let mut marked = attached(&old);
    marked.flushed_at_stop = true;
    let refused = attach_to(&temp, &dir, &old, marked);
    assert_refused!(refused, RecordError::Invalid(Check::FlushPhase));
    let new = attach_to(&temp, &dir, &old, attached(&old)).unwrap();
    assert!(!new.flushed_at_stop);
}

#[test]
fn of_two_seals_from_one_state_exactly_one_wins_and_the_record_is_its_whole() {
    for _round in 0..20 {
        let (_temp, dir) = with(&record(1));
        dir.set_phase(&record(1).identity(), Phase::Serving)
            .unwrap();
        let start = dir.read(BOOT).unwrap().unwrap();
        let (dir, start, barrier) = (&dir, &start, &Barrier::new(2));
        let results = thread::scope(|scope| {
            let seals = [1001, 1002].map(|new| {
                scope.spawn(move || {
                    barrier.wait();
                    switch(dir, &start.identity(), 1000, new)
                })
            });
            seals.map(|seal| seal.join().unwrap())
        });
        let winner = match results {
            [
                Ok(()),
                Err(RecordError::SealUnfinished | RecordError::NotTheWriteFile),
            ] => 1001,
            [
                Err(RecordError::SealUnfinished | RecordError::NotTheWriteFile),
                Ok(()),
            ] => 1002,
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
fn a_remove_repeated_after_a_new_create_leaves_the_new_record() {
    let old = record(1);
    let (_temp, dir) = with(&old);
    dir.remove(&old.identity()).unwrap();
    let mut new = old.clone();
    new.bind_counter += 1;
    new.owner_tag += 1;
    dir.create(&new).unwrap();
    assert_refused!(dir.remove(&old.identity()), RecordError::OtherBind);
    assert_eq!(dir.read(BOOT).unwrap(), Some(new));
}

#[test]
fn a_create_repeated_after_a_remove_writes_the_record_again() {
    let start = record(1);
    let (_temp, dir) = with(&start);
    dir.remove(&start.identity()).unwrap();
    dir.create(&start).unwrap();
    assert_eq!(dir.read(BOOT).unwrap(), Some(start));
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
        |dir, record| dir.finish_seal(&record.identity(), id(1000), sealed(1000), id(2000)),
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
fn a_repeat_of_each_other_step_of_a_seal_syncs_the_directory() {
    type Step = fn(&RecordDir, &Identity<'_>) -> Result<(), RecordError>;
    let steps: [Step; 4] = [
        |dir, who| dir.open_seal(who, id(1000), &new_write(2000)),
        |dir, who| dir.begin_seal(who, id(1000), coming(2000)),
        |dir, who| dir.drop_seal(who, id(1000)),
        |dir, who| dir.close_seal(who, id(2000)),
    ];
    let (temp, dir, start) = serving();
    let who = start.identity();
    for (number, step) in steps.into_iter().enumerate() {
        step(&dir, &who).unwrap();
        let before = file(&temp);
        SYNCED.take();
        step(&dir, &who).unwrap();
        assert_eq!(SYNCED.take(), [place(&temp)], "{number}");
        assert_eq!(file(&temp), before, "{number}");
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

#[test]
fn a_create_whose_directory_sync_failed_is_an_error_with_the_record_in_place() {
    let start = record(1);
    let (_temp, dir) = open();
    FAIL_NEXT_DIRECTORY_SYNC.set(true);
    assert_refused!(dir.create(&start), RecordError::Store(_));
    assert_eq!(dir.read(BOOT).unwrap(), Some(start));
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
    dir.set_phase(&start.identity(), Phase::Serving).unwrap();
    begin(&dir, &start.identity(), 1000, 1001).unwrap();
    dir.finish_seal(&start.identity(), id(1000), layer, id(1001))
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
                    for at in 0..20 {
                        if dir.note_recovery(&start.identity(), at).is_err() {
                            break;
                        }
                    }
                });
            }
            begin.wait();
            // The writers can keep the lock past its limit on a loaded host.
            // Each try waits out that limit, so the tries are few.
            let mut removed = dir.remove(&start.identity());
            for _ in 0..30 {
                if !matches!(removed, Err(RecordError::Busy)) {
                    break;
                }
                removed = dir.remove(&start.identity());
            }
            removed.unwrap();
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
            Self::Seal => dir.open_seal(identity, id(1000), &new_write(1001)),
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
        // A seal is for a serving record: it is refused before it writes.
        (Call::Seal, true) => Outcome::Other("NotServing { phase: Starting }".into()),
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

/// [`expected`] has a seal refused on a starting record for its phase. On a
/// serving record the thing at the pending name is what refuses it.
fn a_seal_of_a_serving_record_with_a_strange_pending_file(kinds: &[Kind]) {
    for &kind in kinds {
        let (temp, dir) = with(&record(1));
        dir.set_phase(&record(1).identity(), Phase::Serving)
            .unwrap();
        let before = file(&temp);
        put(&temp, PENDING_FILE, kind);
        let thing = inode(&temp, PENDING_FILE);
        let dir = Arc::new(dir);
        let outcome = in_time(&dir, Call::Seal);
        assert_eq!(outcome, Outcome::NotAFile(PENDING_FILE), "{kind:?}");
        assert_eq!(inode(&temp, PENDING_FILE), thing, "{kind:?}");
        assert_eq!(file(&temp), before, "{kind:?}");
        assert!(lock_is_free(&dir), "{kind:?}");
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
    a_seal_of_a_serving_record_with_a_strange_pending_file(&kinds);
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
    dir.set_phase(&identity, Phase::Serving).unwrap();
    let last = switch(&dir, &identity, 1000, 1001);
    assert!(last.is_ok(), "{last:?}");
    let full = dir.read(BOOT).unwrap().unwrap();
    assert_eq!(full.layers.len(), MAX_LAYERS);
    assert_eq!(full.write.parent, Some(id(1000)));
    let before = file(&temp);
    let refused = dir.open_seal(&identity, id(1001), &new_write(1002));
    assert_refused!(refused, RecordError::LayersFull);
    assert_eq!(file(&temp), before);
}

/// A directory that holds `record(layers)` at rest, and that record.
fn rested(layers: u128) -> (TempDir, RecordDir, Record) {
    let mut old = record(layers);
    old.phase = Phase::Stopping;
    old.at_rest = true;
    let (temp, dir) = with(&old);
    (temp, dir, old)
}

/// The record of a new attach after `old`, as a caller gives it: the same
/// list with no local file, a new owner tag and a new write file.
fn attached(old: &Record) -> Record {
    let mut new = old.clone();
    new.phase = Phase::Starting;
    new.at_rest = false;
    new.flushed_at_stop = false;
    new.recoveries.clear();
    new.owner_tag += 1;
    new.serve_counter += 1;
    for layer in &mut new.layers {
        layer.local = None;
    }
    let write = next(2000);
    new.write = WriteFile {
        id: write.id,
        parent: None,
        data: write.data,
        index: write.index,
    };
    listed(&mut new);
    new
}

/// Names the last layer as the parent of the write file.
fn listed(new: &mut Record) {
    new.write.parent = new.layers.last().map(|layer| layer.id);
}

/// A layer that the caller lists and that is stored away from the host.
fn stored(number: u128) -> Layer {
    Layer {
        id: id(number),
        size: 1,
        key: Some(format!("key-{number}")),
        stored: false,
        object: None,
        local: None,
    }
}

/// Replaces `old` with `new`. A refusal must leave the record file as it was.
fn attach_to(
    temp: &TempDir,
    dir: &RecordDir,
    old: &Record,
    new: Record,
) -> Result<Record, RecordError> {
    let before = file(temp);
    let written = dir.replace(&old.identity(), Replace::Attach(new));
    if written.is_err() {
        assert_eq!(file(temp), before);
        assert!(lock_is_free(dir));
    }
    written
}

fn ids(record: &Record) -> Vec<Uuid> {
    record.layers.iter().map(|layer| layer.id).collect()
}

#[test]
fn rest_moves_to_stopping_and_marks_in_one_change() {
    for phase in [Phase::Starting, Phase::Serving, Phase::Stopping] {
        let mut start = record(1);
        start.phase = phase;
        let (temp, dir) = with(&start);
        let (_, inode) = file(&temp);
        // The directory sync after the first rename fails, so the file holds
        // what that one rename wrote.
        FAIL_NEXT_DIRECTORY_SYNC.set(true);
        let failed = dir.rest(&start.identity(), start.write.id);
        assert_refused!(failed, RecordError::Store(_), phase);
        start.phase = Phase::Stopping;
        start.at_rest = true;
        assert_eq!(dir.read(BOOT).unwrap(), Some(start.clone()), "{phase:?}");
        assert_ne!(file(&temp).1, inode, "{phase:?}");
        assert_eq!(names(&temp), [RECORD_FILE, LOCK_FILE]);
        // A repeat writes nothing and syncs.
        let before = file(&temp);
        SYNCED.take();
        dir.rest(&start.identity(), start.write.id).unwrap();
        assert_eq!(file(&temp), before, "{phase:?}");
        assert_eq!(SYNCED.take(), [place(&temp)], "{phase:?}");
    }
}

#[test]
fn rest_is_refused_for_a_failed_record_and_for_another_write_file() {
    for reason in REASONS {
        let mut start = record(1);
        start.phase = Phase::Failed(reason);
        let (temp, dir) = with(&start);
        let before = file(&temp);
        let refused = dir.rest(&start.identity(), start.write.id);
        assert_refused!(refused, RecordError::VolumeFailed(said) if said == reason, reason);
        assert_eq!(file(&temp), before, "{reason:?}");
    }
    let (_, _, at_rest) = rested(1);
    for start in [record(1), at_rest] {
        let (temp, dir) = with(&start);
        let before = file(&temp);
        for other in [id(1), id(999)] {
            let refused = dir.rest(&start.identity(), other);
            assert_refused!(refused, RecordError::NotTheWriteFile, other);
        }
        let mut identity = start.identity();
        identity.owner_tag += 1;
        let refused = dir.rest(&identity, start.write.id);
        assert_refused!(refused, RecordError::OtherOwner);
        assert_eq!(file(&temp), before);
    }
}

#[test]
fn a_record_at_rest_takes_no_seal_and_loses_the_mark_when_it_fails() {
    for reason in REASONS {
        let start = record(1);
        let (temp, dir) = with(&start);
        let identity = start.identity();
        dir.set_phase(&identity, Phase::Serving).unwrap();
        switch(&dir, &identity, 1000, 1001).unwrap();
        dir.set_phase(&identity, Phase::Stopping).unwrap();
        dir.rest(&start.identity(), id(1001)).unwrap();
        let before = file(&temp);
        // No new seal, and a repeat of the last one writes nothing.
        let refused = dir.open_seal(&identity, id(1001), &new_write(1002));
        assert_refused!(refused, RecordError::NotServing { .. });
        dir.finish_seal(&identity, id(1000), sealed(1000), id(1001))
            .unwrap();
        assert_eq!(file(&temp), before);
        dir.set_list_version(&start.identity(), 9).unwrap();
        let mut expected = dir.read(BOOT).unwrap().unwrap();
        assert!(expected.at_rest);
        let failed = Phase::Failed(reason);
        dir.set_phase(&start.identity(), failed).unwrap();
        expected.phase = failed;
        expected.at_rest = false;
        assert_eq!(dir.read(BOOT).unwrap(), Some(expected), "{reason:?}");
    }
}

#[test]
fn an_attach_is_refused_while_the_old_record_is_not_at_rest() {
    let failed = REASONS.map(Phase::Failed);
    let live = [Phase::Starting, Phase::Serving, Phase::Stopping];
    for phase in live.into_iter().chain(failed) {
        let mut old = record(1);
        old.phase = phase;
        let (temp, dir) = with(&old);
        let refused = attach_to(&temp, &dir, &old, attached(&old));
        match phase {
            Phase::Failed(reason) => {
                assert_refused!(refused, RecordError::VolumeFailed(said) if said == reason, phase);
            }
            _ => assert_refused!(refused, RecordError::NotAtRest { phase: said } if said == phase),
        }
    }

    // A record at rest, and each new record that is not a new start of it.
    let (temp, dir, old) = rested(1);
    let spoiled = |spoil: fn(&mut Record)| {
        let mut new = attached(&old);
        spoil(&mut new);
        attach_to(&temp, &dir, &old, new)
    };
    let spoils: [fn(&mut Record); 3] = [
        |new| new.phase = Phase::Serving,
        |new| new.at_rest = true,
        |new| new.recoveries = vec![4],
    ];
    for (case, spoil) in spoils.into_iter().enumerate() {
        assert_refused!(spoiled(spoil), RecordError::NotANewStart, case);
    }
    let other_boot = spoiled(|new| new.boot_id = "boot-b".into());
    assert_refused!(other_boot, RecordError::OtherBoot);
    let other_volume = spoiled(|new| new.volume_id = "volume-b".into());
    assert_refused!(other_volume, RecordError::OtherVolume);
    let same_tag = spoiled(|new| new.owner_tag -= 1);
    assert_refused!(same_tag, RecordError::SameOwnerTag);

    // Another attach with the old identity finds the new one.
    attach_to(&temp, &dir, &old, attached(&old)).unwrap();
    let mut other = attached(&old);
    other.owner_tag += 1;
    let late = attach_to(&temp, &dir, &old, other);
    assert_refused!(late, RecordError::OtherOwner);
}

#[test]
fn a_replace_whose_directory_sync_failed_is_repeated_and_answers_as_the_first_call() {
    let (temp, dir, old) = rested(1);
    let mut new = attached(&old);
    new.bind_counter += 1;
    let replace = |new: &Record| dir.replace(&old.identity(), Replace::Attach(new.clone()));
    // The directory sync of the first call fails. The new record is in
    // place already.
    FAIL_NEXT_DIRECTORY_SYNC.set(true);
    assert_refused!(replace(&new), RecordError::Store(_));
    let there = dir.read(BOOT).unwrap().unwrap();
    assert_eq!(there.owner_tag, new.owner_tag);
    let before = file(&temp);
    // No success while the sync does not succeed.
    FAIL_NEXT_DIRECTORY_SYNC.set(true);
    assert_refused!(replace(&new), RecordError::Io(_));
    SYNCED.take();
    assert_eq!(replace(&new).unwrap(), there);
    assert_eq!(SYNCED.take(), [place(&temp)]);
    // Another record under the old identity is not a repeat.
    let mut other = new.clone();
    other.node_counter += 1;
    assert_refused!(replace(&other), RecordError::OtherBind);
    assert_eq!(file(&temp), before);
}

#[test]
fn a_record_that_no_attach_writes_is_not_a_repeat_of_a_replace() {
    type Change = fn(&RecordDir, &Record);
    let failed: Change = |dir, there| {
        let phase = Phase::Failed(FailReason::FlushFailed);
        dir.set_phase(&there.identity(), phase).unwrap();
    };
    let at_rest: Change = |dir, there| {
        dir.rest(&there.identity(), there.write.id).unwrap();
    };
    let recovered: Change = |dir, there| {
        dir.note_recovery(&there.identity(), 5).unwrap();
    };
    for change in [failed, at_rest, recovered] {
        let (temp, dir, old) = rested(1);
        let replace = |new| dir.replace(&old.identity(), Replace::Attach(new));
        let there = replace(attached(&old)).unwrap();
        change(&dir, &there);
        let changed = dir.read(BOOT).unwrap().unwrap();
        let before = file(&temp);
        assert_refused!(replace(changed), RecordError::OtherOwner);
        assert_eq!(file(&temp), before);
    }
}

#[test]
fn only_the_replaced_identity_gets_the_answer_of_a_repeat() {
    let (temp, dir, first) = rested(1);
    let second = dir
        .replace(&first.identity(), Replace::Attach(attached(&first)))
        .unwrap();
    dir.rest(&second.identity(), second.write.id).unwrap();
    let second = dir.read(BOOT).unwrap().unwrap();
    let mut new = attached(&second);
    let write = next(3000);
    (new.write.id, new.write.data, new.write.index) = (write.id, write.data, write.index);
    let replace = |old: &Record| dir.replace(&old.identity(), Replace::Attach(new.clone()));
    let third = replace(&second).unwrap();
    let before = file(&temp);
    assert_refused!(replace(&first), RecordError::OtherOwner);
    assert_eq!(replace(&second).unwrap(), third);
    assert_eq!(file(&temp), before);
}

#[test]
fn a_repeat_of_a_replace_with_another_bind_counter_is_refused() {
    let (temp, dir, old) = rested(1);
    let mut new = attached(&old);
    new.bind_counter += 1;
    let written = dir
        .replace(&old.identity(), Replace::Attach(new.clone()))
        .unwrap();
    let before = file(&temp);
    let mut stale = old.clone();
    stale.bind_counter -= 1;
    let refused = dir.replace(&stale.identity(), Replace::Attach(new.clone()));
    assert_refused!(refused, RecordError::OtherBind);
    let repeat = dir.replace(&old.identity(), Replace::Attach(new));
    assert_eq!(repeat.unwrap(), written);
    assert_eq!(file(&temp), before);
}

#[test]
fn an_attach_keeps_a_local_layer_only_when_its_id_is_in_the_list() {
    let mut old = record(3);
    old.layers[2].key = None;
    old.phase = Phase::Stopping;
    old.at_rest = true;
    let (temp, dir) = with(&old);
    let mut new = attached(&old);
    new.list_version += 1;
    new.layers[2].key = None;
    new.layers.remove(1);
    new.layers.push(stored(4));
    listed(&mut new);
    let written = attach_to(&temp, &dir, &old, new.clone()).unwrap();
    let mut expected = new;
    expected.layers = vec![old.layers[0].clone(), old.layers[2].clone(), stored(4)];
    assert_eq!(written, expected);
    assert_eq!(dir.read(BOOT).unwrap(), Some(expected));
}

#[test]
fn an_attach_whose_list_lacks_the_last_local_layer_is_refused() {
    let (temp, dir, old) = rested(3);
    for keep in [2, 0] {
        let mut new = attached(&old);
        new.list_version += 1;
        new.layers.truncate(keep);
        new.layers.push(stored(4));
        listed(&mut new);
        let refused = attach_to(&temp, &dir, &old, new);
        assert_refused!(refused, RecordError::ListLacksLayer, keep);
    }
}

#[test]
fn an_attach_with_the_same_list_version_and_another_list_is_refused() {
    let (temp, dir, old) = rested(3);
    let changes: [fn(&mut Vec<Layer>); 4] = [
        |layers| drop(layers.remove(0)),
        |layers| layers.swap(0, 1),
        |layers| layers.insert(0, stored(4)),
        |layers| layers.push(stored(4)),
    ];
    for (case, change) in changes.into_iter().enumerate() {
        let mut new = attached(&old);
        change(&mut new.layers);
        listed(&mut new);
        let refused = attach_to(&temp, &dir, &old, new);
        assert_refused!(refused, RecordError::OtherList, case);
    }
    attach_to(&temp, &dir, &old, attached(&old)).unwrap();
}

#[test]
fn an_attach_with_a_layer_that_is_neither_here_nor_stored_is_refused() {
    let (temp, dir, old) = rested(1);
    let mut new = attached(&old);
    new.list_version += 1;
    let mut nowhere = stored(4);
    nowhere.key = None;
    new.layers.push(nowhere);
    listed(&mut new);
    let refused = attach_to(&temp, &dir, &old, new);
    assert_refused!(refused, RecordError::Invalid(Check::LayerSource));
}

#[test]
fn an_attach_with_a_size_a_key_or_a_file_that_differs_is_refused() {
    let (temp, dir, old) = rested(2);
    let differs: [fn(&mut Layer); 4] = [
        |layer| layer.size += 1,
        |layer| layer.key = Some("another".into()),
        |layer| layer.local.as_mut().unwrap().file = "another".into(),
        |layer| layer.local.as_mut().unwrap().digest = Some("f".repeat(64)),
    ];
    for (case, differ) in differs.into_iter().enumerate() {
        let mut new = attached(&old);
        new.layers[0].local = old.layers[0].local.clone();
        differ(&mut new.layers[0]);
        let refused = attach_to(&temp, &dir, &old, new);
        assert_refused!(refused, RecordError::LayerDiffers, case);
    }
    // A value that the list leaves out is no difference.
    let mut new = attached(&old);
    new.layers[0].key = None;
    new.layers[0].local = old.layers[0].local.clone();
    new.layers[0].local.as_mut().unwrap().digest = None;
    let written = attach_to(&temp, &dir, &old, new).unwrap();
    assert_eq!(written.layers, old.layers);
}

#[test]
fn an_attach_with_a_lower_counter_or_list_version_is_refused() {
    let (temp, dir, old) = rested(1);
    let spoiled = |spoil: fn(&mut Record)| {
        let mut new = attached(&old);
        spoil(&mut new);
        attach_to(&temp, &dir, &old, new)
    };
    let bind = spoiled(|new| new.bind_counter -= 1);
    assert_refused!(
        bind,
        RecordError::BindCounterLower {
            stored: 7,
            asked: 6
        }
    );
    let counter = spoiled(|new| new.node_counter -= 1);
    assert_refused!(
        counter,
        RecordError::NodeCounterLower {
            stored: 5,
            asked: 4
        }
    );
    let list = spoiled(|new| new.list_version -= 1);
    assert_refused!(
        list,
        RecordError::ListVersionLower {
            stored: 3,
            asked: 2
        }
    );
    let holder = spoiled(|new| new.holder = "holder-b".into());
    assert_refused!(holder, RecordError::OtherHolder);
    // Higher ones are taken, and with them another holder.
    let higher = spoiled(|new| {
        new.bind_counter += 1;
        new.node_counter += 1;
        new.holder = "holder-b".into();
    });
    assert_eq!(higher.unwrap().holder, "holder-b");
}

#[test]
fn an_attach_that_uses_an_old_write_file_or_layer_again_is_refused() {
    let (temp, dir, old) = rested(2);
    let again: [fn(&mut Record); 8] = [
        |new| new.write.id = id(1000),
        // A layer that left the list: its ID is used all the same.
        |new| new.write.id = id(1),
        |new| new.write.data = "write.data".into(),
        |new| new.write.data = "write.index".into(),
        |new| new.write.index = "write.data".into(),
        |new| new.write.data = "layer-1".into(),
        |new| new.write.index = "layer-2".into(),
        // The old write file was never sealed, so no layer has its ID.
        |new| {
            new.layers.push(stored(1000));
            listed(new);
        },
    ];
    for (case, spoil) in again.into_iter().enumerate() {
        let mut new = attached(&old);
        new.list_version += 1;
        new.layers.remove(0);
        spoil(&mut new);
        let refused = attach_to(&temp, &dir, &old, new);
        assert_refused!(refused, RecordError::UsedAgain, case);
    }
}

#[test]
fn an_attach_that_gives_a_layer_a_file_of_the_old_record_is_refused() {
    let mut old = record(3);
    old.layers[2].local = None;
    old.phase = Phase::Stopping;
    old.at_rest = true;
    let (temp, dir) = with(&old);
    let local = |name: &str| {
        Some(LocalFile {
            file: name.into(),
            digest: None,
        })
    };
    // The old record holds layer 3 with no local copy.
    for name in ["write.data", "write.index"] {
        let mut new = attached(&old);
        new.layers[2].local = local(name);
        let refused = attach_to(&temp, &dir, &old, new);
        assert_refused!(refused, RecordError::UsedAgain, name);
    }
    // Layer 4 is new to the list and gets the file of layer 1, which left.
    let mut new = attached(&old);
    new.list_version += 1;
    new.layers.remove(0);
    new.layers.push(stored(4));
    new.layers[2].local = local("layer-1");
    listed(&mut new);
    let refused = attach_to(&temp, &dir, &old, new);
    assert_refused!(refused, RecordError::UsedAgain);
    // The file that the old record has for the layer itself is taken.
    let mut new = attached(&old);
    new.layers[1].local = old.layers[1].local.clone();
    attach_to(&temp, &dir, &old, new).unwrap();
}

#[test]
fn a_replace_that_stopped_before_its_rename_leaves_the_old_record() {
    let (temp, dir, old) = rested(1);
    let pending = temp.path().join(PENDING_FILE);
    // A directory at the pending name stops a replace before its rename.
    std::fs::create_dir(&pending).unwrap();
    let refused = attach_to(&temp, &dir, &old, attached(&old));
    assert_refused!(refused, RecordError::NotAFile(PENDING_FILE));
    assert_eq!(dir.read(BOOT).unwrap(), Some(old.clone()));
    std::fs::remove_dir(&pending).unwrap();
    // What a replace that stopped in its write leaves there.
    std::fs::write(&pending, b"half a record").unwrap();
    assert_eq!(dir.read(BOOT).unwrap(), Some(old.clone()));
    let written = attach_to(&temp, &dir, &old, attached(&old)).unwrap();
    assert_eq!(dir.read(BOOT).unwrap(), Some(written));
    assert_eq!(names(&temp), [RECORD_FILE, LOCK_FILE]);
}

#[test]
fn of_two_replaces_from_one_record_exactly_one_wins() {
    for _round in 0..20 {
        let (_temp, dir, old) = rested(1);
        let mut second = attached(&old);
        second.owner_tag += 1;
        let (dir, old, barrier) = (&dir, &old, &Barrier::new(2));
        let results = thread::scope(|scope| {
            let replaces = [attached(old), second].map(|new| {
                scope.spawn(move || {
                    barrier.wait();
                    dir.replace(&old.identity(), Replace::Attach(new))
                })
            });
            replaces.map(|replace| replace.join().unwrap())
        });
        let winner = match results {
            [Ok(winner), Err(RecordError::OtherOwner)] => winner,
            [Err(RecordError::OtherOwner), Ok(winner)] => winner,
            other => panic!("{other:?}"),
        };
        assert_eq!(dir.read(BOOT).unwrap(), Some(winner));
    }
}

#[test]
fn no_layer_is_put_before_one_that_stays_and_none_that_left_comes_back() {
    let (temp, dir, old) = rested(2);

    // Layer 9 takes the place of layer 1.
    let mut new = attached(&old);
    new.list_version += 1;
    new.layers[0] = stored(9);
    listed(&mut new);
    let second = attach_to(&temp, &dir, &old, new).unwrap();
    assert_eq!(ids(&second), [id(9), id(2)]);

    // A seal, a rest, and an attach with the same list.
    dir.set_phase(&second.identity(), Phase::Serving).unwrap();
    switch(&dir, &second.identity(), 2000, 2001).unwrap();
    stopped_well(&dir, &second);
    dir.rest(&second.identity(), id(2001)).unwrap();
    let second = dir.read(BOOT).unwrap().unwrap();
    let mut new = attached(&second);
    new.write.id = id(3000);
    new.write.data = "data-3000".into();
    new.write.index = "index-3000".into();
    let third = attach_to(&temp, &dir, &second, new).unwrap();
    assert_eq!(ids(&third), [id(9), id(2), id(2000)]);
    assert_eq!(third.layers, second.layers);

    // Layer 8 takes the place of layers 9 and 2, before the sealed one.
    dir.rest(&third.identity(), id(3000)).unwrap();
    let third = dir.read(BOOT).unwrap().unwrap();
    let mut new = attached(&third);
    new.list_version += 1;
    new.layers.drain(..2);
    new.layers.insert(0, stored(8));
    listed(&mut new);
    new.write.id = id(4000);
    new.write.data = "data-4000".into();
    new.write.index = "index-4000".into();
    let fourth = attach_to(&temp, &dir, &third, new).unwrap();
    assert_eq!(ids(&fourth), [id(8), id(2000)]);
    assert_eq!(fourth.layers[1], third.layers[2]);
}

#[test]
fn an_attach_whose_list_drops_a_layer_with_no_key_is_refused() {
    let mut old = record(3);
    old.layers[1].key = None;
    old.phase = Phase::Stopping;
    old.at_rest = true;
    let (temp, dir) = with(&old);
    let mut new = attached(&old);
    new.list_version += 1;
    new.layers.remove(1);
    listed(&mut new);
    let refused = attach_to(&temp, &dir, &old, new);
    assert_refused!(refused, RecordError::ListDropsLayerWithNoKey);
}

#[test]
fn an_attach_whose_list_turns_two_layers_round_is_refused() {
    let (temp, dir, old) = rested(3);
    let mut new = attached(&old);
    new.list_version += 1;
    new.layers.swap(0, 1);
    listed(&mut new);
    let refused = attach_to(&temp, &dir, &old, new);
    assert_refused!(refused, RecordError::ListTurnsLayers);
}

#[test]
fn a_marked_directory_takes_no_seal_no_rest_and_no_good_last_flush() {
    let start = record(1);
    let (temp, dir) = with(&start);
    dir.set_phase(&start.identity(), Phase::Stopping).unwrap();
    assert!(!dir.flush_marked().unwrap());
    // Any entry is the mark, also a link to nothing.
    std::os::unix::fs::symlink("nowhere", temp.path().join(FLUSH_FAILED_FILE)).unwrap();
    assert!(dir.flush_marked().unwrap());
    let before = file(&temp);
    let identity = start.identity();
    let refused = [
        dir.set_flushed_at_stop(&identity),
        dir.rest(&identity, id(1000)),
        dir.open_seal(&identity, id(1000), &new_write(1001)),
    ];
    for call in refused {
        assert_refused!(call, RecordError::VolumeFailed(FailReason::FlushFailed));
    }
    assert_eq!(file(&temp), before);
}

#[test]
fn no_record_names_a_file_like_the_mark_of_a_failed_flush() {
    let (_temp, dir) = open();
    let mut taken = record(1);
    taken.write.data = FLUSH_FAILED_FILE.into();
    assert_refused!(dir.create(&taken), RecordError::Invalid(_));
}

#[test]
fn a_mark_with_no_record_takes_no_new_record_and_stays() {
    let (temp, dir) = open();
    let mark = temp.path().join(FLUSH_FAILED_FILE);
    std::fs::write(&mark, b"").unwrap();
    let refused = dir.create(&record(1));
    assert_refused!(refused, RecordError::MarkWithoutRecord);
    let refused = dir.remove(&record(1).identity());
    assert_refused!(refused, RecordError::MarkWithoutRecord);
    assert!(mark.exists());
    assert!(dir.read_of_any_boot().unwrap().is_none());
}

#[test]
fn a_remove_takes_the_mark_only_of_a_record_that_says_failed() {
    let start = record(1);
    let (temp, dir) = with(&start);
    let mark = temp.path().join(FLUSH_FAILED_FILE);
    std::fs::write(&mark, b"").unwrap();
    let identity = start.identity();
    let before = file(&temp);
    let refused = dir.remove(&identity);
    assert_refused!(refused, RecordError::VolumeFailed(FailReason::FlushFailed));
    assert_eq!(file(&temp), before);
    assert!(mark.exists());
    dir.set_phase(&identity, Phase::Failed(FailReason::FlushFailed))
        .unwrap();
    // The mark goes first: when it cannot go, the record stays.
    std::fs::remove_file(&mark).unwrap();
    std::fs::create_dir(&mark).unwrap();
    let kept = file(&temp);
    assert_refused!(dir.remove(&identity), RecordError::MarkIsFolder);
    assert_eq!(file(&temp), kept);
    assert!(mark.is_dir());
    std::fs::remove_dir(&mark).unwrap();
    // The record goes only once the folder says on disk that the mark is gone.
    std::fs::write(&mark, b"").unwrap();
    FAIL_DIRECTORY_SYNC_AT.set(2);
    assert_refused!(dir.remove(&identity), RecordError::Io(_));
    assert!(!mark.exists());
    assert_eq!(file(&temp), kept);
    std::fs::write(&mark, b"").unwrap();
    SYNCED.take();
    dir.remove(&identity).unwrap();
    // Before the mark, between it and the record, and after the record.
    assert_eq!(SYNCED.take().len(), 3);
    assert!(!mark.exists());
    assert!(dir.read_of_any_boot().unwrap().is_none());
}

#[test]
fn a_look_for_the_mark_that_fails_takes_no_seal_no_rest_and_no_good_last_flush() {
    let start = record(1);
    let (temp, dir) = with(&start);
    dir.set_phase(&start.identity(), Phase::Stopping).unwrap();
    let before = file(&temp);
    let identity = start.identity();
    FAIL_MARK_LOOK.set(true);
    let refused = [
        dir.set_flushed_at_stop(&identity),
        dir.rest(&identity, id(1000)),
        dir.open_seal(&identity, id(1000), &new_write(1001)),
        dir.replace(&identity, Replace::Attach(record(1))).map(drop),
    ];
    FAIL_MARK_LOOK.set(false);
    for call in refused {
        assert_refused!(call, RecordError::Io(_));
    }
    assert_eq!(file(&temp), before);
}

#[test]
fn a_marked_directory_takes_no_replace_also_not_as_a_repeat() {
    let (temp, dir, old) = rested(1);
    let new = attached(&old);
    let mark = temp.path().join(FLUSH_FAILED_FILE);
    std::fs::write(&mark, b"").unwrap();
    let refused = attach_to(&temp, &dir, &old, new.clone());
    assert_refused!(refused, RecordError::VolumeFailed(FailReason::FlushFailed));
    std::fs::remove_file(&mark).unwrap();
    attach_to(&temp, &dir, &old, new.clone()).unwrap();
    std::fs::write(&mark, b"").unwrap();
    let repeated = attach_to(&temp, &dir, &old, new);
    assert_refused!(repeated, RecordError::VolumeFailed(FailReason::FlushFailed));
}

/// A stopped record whose write file 1000 is sealed, with no key yet.
fn with_a_sealed_layer() -> (TempDir, RecordDir, Record) {
    let (temp, dir) = with(&record(1));
    let start = record(1);
    dir.set_phase(&start.identity(), Phase::Serving).unwrap();
    switch(&dir, &start.identity(), 1000, 1001).unwrap();
    dir.set_phase(&start.identity(), Phase::Stopping).unwrap();
    let record = dir.read(BOOT).unwrap().unwrap();
    (temp, dir, record)
}

#[test]
fn a_sealed_layer_takes_a_key_and_the_same_key_again_writes_nothing() {
    let (temp, dir, start) = with_a_sealed_layer();
    dir.set_layer_key(&start.identity(), id(1000), "key-1")
        .unwrap();
    let mut keyed = start.clone();
    keyed.layers.last_mut().unwrap().key = Some("key-1".into());
    assert_eq!(dir.read(BOOT).unwrap(), Some(keyed.clone()));
    let before = file(&temp);
    SYNCED.take();
    dir.set_layer_key(&start.identity(), id(1000), "key-1")
        .unwrap();
    assert_eq!(file(&temp), before);
    assert_eq!(SYNCED.take(), [place(&temp)]);
}

#[test]
fn a_layer_keeps_the_first_key_that_it_got() {
    let (temp, dir, start) = with_a_sealed_layer();
    dir.set_layer_key(&start.identity(), id(1000), "key-1")
        .unwrap();
    let before = file(&temp);
    let other = dir.set_layer_key(&start.identity(), id(1000), "key-2");
    assert_refused!(other, RecordError::LayerDiffers);
    assert_eq!(file(&temp), before);
}

#[test]
fn a_key_for_a_layer_that_the_record_does_not_list_is_refused() {
    let (temp, dir, start) = with_a_sealed_layer();
    let before = file(&temp);
    // An ID that nothing has, and the ID of the write file.
    for layer in [id(9999), start.write.id] {
        let refused = dir.set_layer_key(&start.identity(), layer, "key-1");
        assert_refused!(refused, RecordError::NoLayer);
    }
    let empty = dir.set_layer_key(&start.identity(), id(1000), "");
    assert_refused!(empty, RecordError::Invalid(Check::Key));
    assert_eq!(file(&temp), before);
}

#[test]
fn a_key_of_another_serve_is_refused() {
    let (temp, dir, start) = with_a_sealed_layer();
    let before = file(&temp);
    let mut other = start.identity();
    other.owner_tag += 1;
    let refused = dir.set_layer_key(&other, id(1000), "key-1");
    assert_refused!(refused, RecordError::OtherOwner);
    assert_eq!(file(&temp), before);
}

#[test]
fn a_key_whose_directory_sync_failed_is_synced_by_a_repeat() {
    let (temp, dir, start) = with_a_sealed_layer();
    FAIL_NEXT_DIRECTORY_SYNC.set(true);
    let failed = dir.set_layer_key(&start.identity(), id(1000), "key-1");
    assert_refused!(failed, RecordError::Store(_));
    let before = file(&temp);
    // A repeat that cannot sync is an error too.
    FAIL_NEXT_DIRECTORY_SYNC.set(true);
    let again = dir.set_layer_key(&start.identity(), id(1000), "key-1");
    assert_refused!(again, RecordError::Io(_));
    SYNCED.take();
    dir.set_layer_key(&start.identity(), id(1000), "key-1")
        .unwrap();
    assert_eq!(SYNCED.take(), [place(&temp)]);
    assert_eq!(file(&temp), before);
}

#[test]
fn a_seal_is_still_a_repeat_after_its_layer_got_a_key() {
    let (temp, dir, start) = with_a_sealed_layer();
    dir.set_layer_key(&start.identity(), id(1000), "key-1")
        .unwrap();
    let before = file(&temp);
    let seal = |sealed| dir.finish_seal(&start.identity(), id(1000), sealed, id(1001));
    seal(sealed(1000)).unwrap();
    let mut same = sealed(1000);
    same.key = Some("key-1".into());
    seal(same).unwrap();
    // A seal that names another key, size or file is no repeat.
    let others: [fn(&mut SealedLayer); 3] = [
        |other| other.key = Some("key-2".into()),
        |other| other.size += 1,
        |other| other.local.file.push('x'),
    ];
    for change in others {
        let mut other = sealed(1000);
        change(&mut other);
        assert_refused!(seal(other), RecordError::NoSuchSeal);
    }
    assert_eq!(file(&temp), before);
}

#[test]
fn an_attach_is_still_a_repeat_after_a_layer_got_a_key() {
    let (temp, dir, start) = with_a_sealed_layer();
    dir.rest(&start.identity(), start.write.id).unwrap();
    let mut listed = start.clone();
    listed.owner_tag += 1;
    listed.serve_counter += 1;
    listed.phase = Phase::Starting;
    listed.recoveries.clear();
    listed.write = WriteFile {
        id: id(2000),
        parent: Some(id(1000)),
        data: "data-2000".into(),
        index: "index-2000".into(),
    };
    let attach = || dir.replace(&start.identity(), Replace::Attach(listed.clone()));
    let attached = attach().unwrap();
    dir.set_layer_key(&attached.identity(), id(1000), "key-1")
        .unwrap();
    let before = file(&temp);
    let again = attach().unwrap();
    assert_eq!(again.layers.last().unwrap().key.as_deref(), Some("key-1"));
    assert_eq!(file(&temp), before);
}

#[test]
fn a_failed_record_takes_no_new_seal() {
    for reason in [
        FailReason::TriesUsedUp,
        FailReason::NotOurs,
        FailReason::FlushFailed,
    ] {
        let start = record(1);
        let (_temp, dir) = with(&start);
        let serve = start.identity();
        dir.set_phase(&serve, Phase::Serving).unwrap();
        let seal = || dir.finish_seal(&serve, id(1000), sealed(1000), id(1001));
        switch(&dir, &serve, 1000, 1001).unwrap();
        dir.set_phase(&serve, Phase::Failed(reason)).unwrap();
        let before = dir.read(BOOT).unwrap();

        let refused = dir.open_seal(&serve, id(1001), &new_write(1002));
        assert!(
            matches!(refused, Err(RecordError::VolumeFailed(said)) if said == reason),
            "{reason:?}: {refused:?}"
        );
        assert_eq!(dir.read(BOOT).unwrap(), before);

        // The seal that was done stays done, also after its layer got a key.
        seal().unwrap();
        dir.set_layer_key(&serve, id(1000), "key-1").unwrap();
        seal().unwrap();
    }
}

#[test]
fn a_record_marked_deleted_keeps_the_mark_and_a_repeat_writes_nothing() {
    let start = record(0);
    let (temp, dir) = with(&start);
    // A record with no mark has the bytes that it had before the field.
    assert!(
        !String::from_utf8(file(&temp).0)
            .unwrap()
            .contains("deleted")
    );
    dir.mark_deleted(&start.identity()).unwrap();
    let marked = Record {
        deleted: true,
        coming_write: None,
        held_seal: None,
        ..start.clone()
    };
    assert_eq!(dir.read_of_any_boot().unwrap(), Some(marked));
    let written = file(&temp);
    dir.mark_deleted(&start.identity()).unwrap();
    assert_eq!(file(&temp), written);
}

#[test]
fn a_record_marked_deleted_takes_no_seal_no_change_and_no_new_serve() {
    let start = record(0);
    let (temp, dir) = with(&start);
    dir.mark_deleted(&start.identity()).unwrap();
    let written = file(&temp);
    let identity = start.identity();
    let refused = |done: Result<(), RecordError>| {
        assert!(matches!(done, Err(RecordError::Deleted)), "{done:?}");
    };
    refused(dir.open_seal(&identity, start.write.id, &new_write(2)));
    refused(dir.rest(&identity, start.write.id));
    refused(dir.set_phase(&identity, Phase::Stopping));
    refused(dir.set_list_version(&identity, start.list_version + 1));
    refused(dir.note_recovery(&identity, 9).map(drop));
    let new = Record {
        bind_counter: start.bind_counter + 1,
        owner_tag: start.owner_tag + 1,
        phase: Phase::Starting,
        recoveries: Vec::new(),
        deleted: false,
        coming_write: None,
        held_seal: None,
        ..start.clone()
    };
    refused(dir.replace(&identity, Replace::Attach(new)).map(drop));
    assert_eq!(file(&temp), written);
    dir.remove(&identity).unwrap();
    assert_eq!(dir.read_of_any_boot().unwrap(), None);
}

#[test]
fn a_full_disk_does_not_stop_the_mark_of_a_deletion() {
    let start = record(1);
    let (temp, dir) = with(&start);
    FAIL_NEXT_STORE_NO_SPACE.set(true);
    dir.mark_deleted(&start.identity()).unwrap();
    assert_eq!(names(&temp), [RECORD_DELETED_FILE, LOCK_FILE]);
    let marked = Record {
        deleted: true,
        coming_write: None,
        held_seal: None,
        ..start.clone()
    };
    assert_eq!(dir.read_of_any_boot().unwrap(), Some(marked));
    // The record is there: a repeat is Ok, and no new record takes its place.
    dir.mark_deleted(&start.identity()).unwrap();
    assert!(matches!(dir.create(&start), Err(RecordError::Deleted)));
    dir.remove(&start.identity()).unwrap();
    assert_eq!(names(&temp), [LOCK_FILE]);
}

#[test]
fn a_mark_with_no_room_even_to_rename_leaves_the_record_as_it_was() {
    let start = record(1);
    let (temp, dir) = with(&start);
    let before = std::fs::read(temp.path().join(RECORD_FILE)).unwrap();
    FAIL_NEXT_STORE_NO_SPACE.set(true);
    FAIL_NEXT_RENAME_NO_SPACE.set(true);
    let marked = dir.mark_deleted(&start.identity());
    assert!(
        matches!(&marked, Err(RecordError::Io(error)) if error.raw_os_error() == Some(Errno::ENOSPC as i32)),
        "{marked:?}"
    );
    assert_eq!(names(&temp), [RECORD_FILE, LOCK_FILE]);
    assert_eq!(
        std::fs::read(temp.path().join(RECORD_FILE)).unwrap(),
        before
    );
    assert_eq!(dir.read_of_any_boot().unwrap(), Some(start.clone()));
    // With room again the same call marks it.
    dir.mark_deleted(&start.identity()).unwrap();
    assert!(dir.read_of_any_boot().unwrap().unwrap().deleted);
}

#[test]
fn only_the_record_that_a_replace_wrote_counts_as_that_replace() {
    let old = record(2);
    let new = attached(&old);
    // What the replace wrote: the new record with the layer files of the old.
    let mut there = new.clone();
    for (layer, had) in there.layers.iter_mut().zip(&old.layers) {
        layer.local.clone_from(&had.local);
    }
    assert!(is_replaced(&there, &old.identity(), &new));
    let mut other = old.clone();
    other.bind_counter -= 1;
    assert!(is_replaced(&there, &other.identity(), &new));
    let mut other = old.clone();
    other.volume_id = "volume-b".into();
    assert!(!is_replaced(&there, &other.identity(), &new));
    let mut different = new.clone();
    different.holder = "holder-b".into();
    assert!(!is_replaced(&there, &old.identity(), &different));
    let mut different = new.clone();
    different.layers[0].size += 1;
    assert!(!is_replaced(&there, &old.identity(), &different));
}

#[test]
fn a_listed_layer_may_leave_out_what_the_record_has_and_may_say_nothing_else() {
    let here = record(1).layers.remove(0);
    let bare = Layer {
        key: None,
        local: None,
        ..here.clone()
    };
    let mut no_digest = here.clone();
    no_digest.local.as_mut().unwrap().digest = None;
    for listed in [&here, &bare, &no_digest] {
        assert!(here.is_listed_as(listed), "{listed:?}");
    }
    let mut size = here.clone();
    size.size += 1;
    let mut key = here.clone();
    key.key = Some("key-other".to_owned());
    let mut file = here.clone();
    file.local.as_mut().unwrap().file = "layer-other".to_owned();
    let mut digest = here.clone();
    digest.local.as_mut().unwrap().digest = Some("2".repeat(64));
    for listed in [&size, &key, &file, &digest] {
        assert!(!here.is_listed_as(listed), "{listed:?}");
    }
    // What the record does not have, a list cannot bring in.
    let with_key = Layer {
        local: None,
        ..here.clone()
    };
    let with_file = Layer {
        key: None,
        ..here.clone()
    };
    for listed in [&with_key, &with_file] {
        assert!(!bare.is_listed_as(listed), "{listed:?}");
    }
}

#[test]
fn a_read_of_any_boot_gives_the_record_of_another_boot_and_writes_nothing() {
    let (temp, dir) = open();
    assert_eq!(dir.read_of_any_boot().unwrap(), None);
    let mut start = record(1);
    start.boot_id = "boot-z".into();
    dir.create(&start).unwrap();
    let before = file(&temp);
    assert_refused!(dir.read(BOOT), RecordError::OtherBoot);
    assert_eq!(dir.read_of_any_boot().unwrap(), Some(start));
    assert_eq!(file(&temp), before);
    // A record that cannot be read is an error, never no record.
    std::fs::write(temp.path().join(RECORD_FILE), b"{").unwrap();
    let cut = dir.read_of_any_boot();
    assert!(cut.is_err(), "{cut:?}");
}

/// Every change of a record that has the tag beside it, each after a new
/// open: the change works and the file reads.
#[test]
fn every_change_keeps_the_replaced_owners_tag() {
    let (temp, dir, old) = rested(1);
    let new = dir
        .replace(&old.identity(), Replace::Attach(attached(&old)))
        .unwrap();
    drop(dir);
    let open = || RecordDir::open(temp.path()).unwrap();
    let who = new.identity();
    open().set_phase(&who, Phase::Serving).unwrap();
    open().set_list_version(&who, new.list_version + 1).unwrap();
    assert_eq!(open().note_recovery(&who, 5).unwrap(), [5]);
    switch(&open(), &who, 2000, 2001).unwrap();
    open().rest(&who, id(2001)).unwrap();
    let rested = open().read(BOOT).unwrap().unwrap();
    assert!(rested.at_rest);
    let tags = |temp: &TempDir| {
        let text = String::from_utf8(file(temp).0).unwrap();
        text.matches("replaced_owner_tag").count()
    };
    assert_eq!(tags(&temp), 1);
    let text = String::from_utf8(file(&temp).0).unwrap();
    assert!(text.contains(&format!("\"replaced_owner_tag\":{},", old.owner_tag)));
    let mut third = attached(&rested);
    let write = next(3000);
    (third.write.id, third.write.data, third.write.index) = (write.id, write.data, write.index);
    third.bind_counter += 1;
    let third = open()
        .replace(&rested.identity(), Replace::Attach(third))
        .unwrap();
    let text = String::from_utf8(file(&temp).0).unwrap();
    assert!(text.contains(&format!("\"replaced_owner_tag\":{},", rested.owner_tag)));
    let counter = format!("\"replaced_bind_counter\":{},", rested.bind_counter);
    assert!(text.contains(&counter));
    // A create with the same record is not told that the record is its own.
    assert_refused!(open().create(&third), RecordError::Exists);
    open().remove(&third.identity()).unwrap();
    assert_eq!(open().read(BOOT).unwrap(), None);
}

/// The identity of the record that is there now is not the identity that was
/// replaced: it gets no answer of a repeat.
#[test]
fn the_current_identity_gets_no_answer_of_a_repeat() {
    let (temp, dir, old) = rested(1);
    let new = attached(&old);
    let there = dir
        .replace(&old.identity(), Replace::Attach(new.clone()))
        .unwrap();
    let before = file(&temp);
    let refused = dir.replace(&there.identity(), Replace::Attach(new));
    assert_refused!(refused, RecordError::NotAtRest { .. });
    assert_eq!(file(&temp), before);
}

/// A bind counter one over the replaced one is not the replaced identity.
#[test]
fn an_identity_one_bind_counter_ahead_gets_no_answer_of_a_repeat() {
    let (temp, dir, old) = rested(1);
    let new = attached(&old);
    dir.replace(&old.identity(), Replace::Attach(new.clone()))
        .unwrap();
    let before = file(&temp);
    let mut ahead = old.clone();
    ahead.bind_counter += 1;
    let refused = dir.replace(&ahead.identity(), Replace::Attach(new));
    assert_refused!(refused, RecordError::OtherBind);
    assert_eq!(file(&temp), before);
}

#[test]
fn a_write_file_goes_only_from_a_record_at_rest_with_no_mark_and_both_names_plain() {
    let start = record(1);
    let (temp, dir) = with(&start);
    let identity = start.identity();
    let (data, index) = (
        temp.path().join(&start.write.data),
        temp.path().join(&start.write.index),
    );
    std::fs::write(&data, b"made-up bytes").unwrap();
    let refused = dir.remove_write_file(&identity);
    assert_refused!(refused, RecordError::NotAtRest { .. });
    dir.set_phase(&identity, Phase::Stopping).unwrap();
    let refused = dir.remove_write_file(&identity);
    assert_refused!(refused, RecordError::NotAtRest { .. });
    dir.rest(&identity, start.write.id).unwrap();
    let before = file(&temp);

    let mark = temp.path().join(FLUSH_FAILED_FILE);
    std::fs::write(&mark, b"").unwrap();
    let refused = dir.remove_write_file(&identity);
    assert_refused!(refused, RecordError::VolumeFailed(FailReason::FlushFailed));
    std::fs::remove_file(&mark).unwrap();

    std::os::unix::fs::symlink("nowhere", &index).unwrap();
    let refused = dir.remove_write_file(&identity);
    assert_refused!(refused, RecordError::NotAFile(_));
    assert!(data.exists());
    std::fs::remove_file(&index).unwrap();
    std::fs::write(&index, b"").unwrap();

    // With a directory that cannot be synced, no file goes.
    FAIL_NEXT_DIRECTORY_SYNC.set(true);
    let refused = dir.remove_write_file(&identity);
    assert_refused!(refused, RecordError::Io(_));
    assert!(data.exists() && index.exists());

    dir.remove_write_file(&identity).unwrap();
    assert!(!data.exists() && !index.exists());
    assert_eq!(file(&temp), before);
}

#[test]
fn start_again_as_takes_a_new_owner_tag_and_refuses_the_old_one() {
    let start = record(1);
    let (temp, dir) = with(&start);
    let identity = start.identity();
    dir.set_phase(&identity, Phase::Stopping).unwrap();
    let before = file(&temp);
    let refused = dir.start_again_as(&identity, start.owner_tag, 5);
    assert_refused!(refused, RecordError::SameOwnerTag);
    assert_eq!(file(&temp), before);

    let tag = start.owner_tag + 1;
    dir.start_again_as(&identity, tag, 5).unwrap();
    let now = dir.read(BOOT).unwrap().unwrap();
    assert_eq!((now.phase, now.owner_tag), (Phase::Starting, tag));
    let before = file(&temp);
    let late = dir.start_again_as(&identity, tag + 1, 6);
    assert_refused!(late, RecordError::OtherOwner);
    assert_eq!(file(&temp), before);
}

#[test]
fn start_again_moves_only_a_stopped_record_whose_flush_is_not_known_and_notes_the_time() {
    let mut start = record(1);
    start.recoveries.clear();
    let (temp, dir) = with(&start);
    let identity = start.identity();
    let again = || dir.start_again(&identity, 5);
    let before = file(&temp);
    // Starting with no recovery and serving.
    assert!(matches!(again(), Err(RecordError::PhaseMove { .. })));
    dir.set_phase(&identity, Phase::Serving).unwrap();
    assert!(matches!(again(), Err(RecordError::PhaseMove { .. })));
    assert_ne!(file(&temp), before);
    stopped_well(&dir, &start);
    let before = file(&temp);
    assert!(matches!(again(), Err(RecordError::PhaseMove { .. })));
    assert_eq!(file(&temp), before);

    let (temp, dir) = with(&start);
    dir.set_phase(&identity, Phase::Stopping).unwrap();
    dir.start_again(&identity, 5).unwrap();
    let there = dir.read(BOOT).unwrap().unwrap();
    assert_eq!((there.phase, there.recoveries), (Phase::Starting, vec![5]));
    let before = file(&temp);
    dir.start_again(&identity, 6).unwrap();
    assert_eq!(file(&temp), before);
}

#[test]
fn start_again_never_moves_a_failed_or_a_marked_record() {
    for marked in [false, true] {
        let start = record(1);
        let (temp, dir) = with(&start);
        let identity = start.identity();
        dir.set_phase(&identity, Phase::Stopping).unwrap();
        if marked {
            std::fs::write(temp.path().join(FLUSH_FAILED_FILE), b"").unwrap();
        } else {
            let failed = Phase::Failed(FailReason::TriesUsedUp);
            dir.set_phase(&identity, failed).unwrap();
        }
        let before = file(&temp);
        let again = dir.start_again(&identity, 5);
        assert!(
            matches!(again, Err(RecordError::VolumeFailed(_))),
            "{again:?}"
        );
        assert_eq!(file(&temp), before);
    }
}

#[test]
fn a_layer_marked_stored_takes_its_key_in_the_same_write() {
    let (temp, dir, start) = with_a_sealed_layer();
    let identity = start.identity();
    // The sync after the rename fails: the file holds what one write put.
    FAIL_NEXT_DIRECTORY_SYNC.set(true);
    let failed = dir.set_layer_stored(&identity, id(1000), "key-1");
    assert_refused!(failed, RecordError::Store(_));
    let mut stored = start.clone();
    let layer = stored.layers.last_mut().unwrap();
    (layer.key, layer.stored) = (Some("key-1".into()), true);
    assert_eq!(dir.read(BOOT).unwrap(), Some(stored.clone()));
    let before = file(&temp);
    dir.set_layer_stored(&identity, id(1000), "key-1").unwrap();
    dir.set_layer_key(&identity, id(1000), "key-1").unwrap();
    // A repeat of the seal that made the layer is still one.
    dir.finish_seal(&identity, id(1000), sealed(1000), id(1001))
        .unwrap();
    assert_eq!(file(&temp), before);
    let other = dir.set_layer_stored(&identity, id(1000), "key-2");
    assert_refused!(other, RecordError::LayerDiffers);
    let none = dir.set_layer_stored(&identity, id(9999), "key-1");
    assert_refused!(none, RecordError::NoLayer);
    assert_eq!(file(&temp), before);
    dir.mark_deleted(&identity).unwrap();
    let deleted = dir.set_layer_stored(&identity, id(1000), "key-1");
    assert_refused!(deleted, RecordError::Deleted);
}

#[test]
fn only_the_record_marks_a_layer_as_stored() {
    let (_temp, dir) = open();
    let mut listed = record(1);
    listed.layers[0].stored = true;
    assert_refused!(dir.create(&listed), RecordError::NotANewStart);

    let (temp, dir, old) = rested(1);
    dir.set_layer_stored(&old.identity(), id(1), "key-1")
        .unwrap();
    let old = dir.read(BOOT).unwrap().unwrap();
    let mut new = attached(&old);
    let claimed = attach_to(&temp, &dir, &old, new.clone());
    assert_refused!(claimed, RecordError::NotANewStart);
    // A new list says nothing of it, and the record keeps the mark.
    new.layers[0].stored = false;
    let written = attach_to(&temp, &dir, &old, new).unwrap();
    assert!(written.layers[0].stored);
}

#[test]
fn a_remove_of_stored_layers_leaves_a_record_with_a_layer_that_has_no_key() {
    let (temp, dir, old) = rested(1);
    let new = dir
        .replace(&old.identity(), Replace::Attach(attached(&old)))
        .unwrap();
    let layer = SealedLayer {
        key: None,
        ..sealed(2000)
    };
    let who = new.identity();
    dir.set_phase(&who, Phase::Serving).unwrap();
    begin(&dir, &who, 2000, 2001).unwrap();
    dir.finish_seal(&who, new.write.id, layer, id(2001))
        .unwrap();
    dir.close_seal(&who, id(2001)).unwrap();
    let before = file(&temp).0;
    assert!(!dir.remove_stored(&new.identity()).unwrap());
    assert_eq!(file(&temp).0, before);
}

#[test]
fn a_record_whose_writes_are_in_doubt_takes_no_step_that_calls_them_good() {
    let start = record(1);
    let (temp, dir) = with(&start);
    let identity = start.identity();
    dir.set_phase(&identity, Phase::Stopping).unwrap();
    dir.set_writes_in_doubt(&identity).unwrap();
    let before = file(&temp);
    let open = dir.open_seal(&identity, id(1000), &new_write(1001));
    assert_refused!(open, RecordError::VolumeFailed(FailReason::FlushFailed));
    let begun = dir.begin_seal(&identity, id(1000), coming(1001));
    assert_refused!(begun, RecordError::VolumeFailed(FailReason::FlushFailed));
    let finish = dir.finish_seal(&identity, id(1000), sealed(1000), id(1001));
    assert_refused!(finish, RecordError::NoSuchSeal);
    let mark = dir.set_flushed_at_stop(&identity);
    assert_refused!(mark, RecordError::VolumeFailed(FailReason::FlushFailed));
    let rest = dir.rest(&identity, id(1000));
    assert_refused!(rest, RecordError::VolumeFailed(FailReason::FlushFailed));
    let again = dir.start_again_as(&identity, start.owner_tag + 1, 5);
    assert_refused!(again, RecordError::VolumeFailed(FailReason::FlushFailed));
    assert_eq!(file(&temp), before);
}

fn serving() -> (TempDir, RecordDir, Record) {
    let (temp, dir) = with(&record(1));
    dir.set_phase(&record(1).identity(), Phase::Serving)
        .unwrap();
    let start = dir.read(BOOT).unwrap().unwrap();
    (temp, dir, start)
}

fn coming(number: u128) -> ComingWrite {
    let NewWrite { id, data, index } = next(number);
    ComingWrite {
        id,
        data,
        index,
        old_data_len: 8192,
        old_index_len: 4096,
        virtual_size: 1 << 30,
        syncing: false,
    }
}

fn new_write(number: u128) -> NewWrite {
    let ComingWrite {
        id, data, index, ..
    } = coming(number);
    NewWrite { id, data, index }
}

#[test]
fn a_seal_begins_and_finishes_and_each_repeat_writes_nothing() {
    let (temp, dir, start) = serving();
    let who = start.identity();
    dir.open_seal(&who, id(1000), &new_write(1001)).unwrap();
    dir.begin_seal(&who, id(1000), coming(1001)).unwrap();
    // With a coming write file a request to seal can be without an answer.
    let refused = dir.may_go_on(&who, id(1001));
    assert_refused!(refused, RecordError::SealUnfinished);
    let mut begun = start.clone();
    begun.held_seal = Some(id(1001));
    begun.coming_write = Some(coming(1001));
    assert_eq!(dir.read(BOOT).unwrap(), Some(begun));
    let before = file(&temp);
    dir.begin_seal(&who, id(1000), coming(1001)).unwrap();
    assert_eq!(file(&temp), before);

    dir.finish_seal(&who, id(1000), sealed(1000), id(1001))
        .unwrap();
    let mut finished = after_seal(&start, 1001);
    finished.held_seal = Some(id(1001));
    assert_eq!(dir.read(BOOT).unwrap(), Some(finished));
    let before = file(&temp);
    dir.finish_seal(&who, id(1000), sealed(1000), id(1001))
        .unwrap();
    assert_eq!(file(&temp), before);

    dir.close_seal(&who, id(1001)).unwrap();
    assert_eq!(dir.read(BOOT).unwrap(), Some(after_seal(&start, 1001)));
    let before = file(&temp);
    dir.close_seal(&who, id(1001)).unwrap();
    assert_eq!(file(&temp), before);
}

#[test]
fn a_seal_does_not_begin_on_another_file_or_over_another_seal() {
    let (temp, dir, start) = serving();
    let who = start.identity();
    let before = file(&temp);
    let refused = dir.begin_seal(&who, id(1001), coming(1002));
    assert_refused!(refused, RecordError::NotTheWriteFile);
    // The ID of a layer, the ID of the write file and a name in use.
    let mut name = coming(1001);
    name.index = start.write.data.clone();
    for used in [coming(1), coming(1000), name] {
        let refused = dir.begin_seal(&who, id(1000), used);
        assert_refused!(refused, RecordError::UsedAgain);
    }
    // A seal begins only under its open ID.
    let refused = dir.begin_seal(&who, id(1000), coming(1001));
    assert_refused!(refused, RecordError::NoSuchSeal);
    assert_eq!(file(&temp), before);

    dir.open_seal(&who, id(1000), &new_write(1001)).unwrap();
    let refused = dir.open_seal(&who, id(1000), &new_write(1002));
    assert_refused!(refused, RecordError::SealUnfinished);
    dir.begin_seal(&who, id(1000), coming(1001)).unwrap();
    let before = file(&temp);
    let refused = dir.close_seal(&who, id(1001));
    assert_refused!(refused, RecordError::SealUnfinished);
    let refused = dir.close_seal(&who, id(1002));
    assert_refused!(refused, RecordError::NoSuchSeal);
    let mut other = coming(1001);
    other.old_data_len += 1;
    let refused = dir.begin_seal(&who, id(1000), other);
    assert_refused!(refused, RecordError::SealUnfinished);
    assert_eq!(file(&temp), before);
}

#[test]
fn a_seal_begins_only_on_a_serving_record() {
    let (temp, dir) = with(&record(1));
    let start = record(1);
    let who = start.identity();
    let refused = dir.begin_seal(&who, id(1000), coming(1001));
    assert_refused!(refused, RecordError::NotServing { .. });
    let start = stopped_well(&dir, &start);
    let refused = dir.begin_seal(&start.identity(), id(1000), coming(1001));
    assert_refused!(refused, RecordError::NotServing { .. });
    let failed = Phase::Failed(FailReason::TriesUsedUp);
    dir.set_phase(&who, failed).unwrap();
    let before = file(&temp);
    let refused = dir.begin_seal(&who, id(1000), coming(1001));
    assert_refused!(refused, RecordError::VolumeFailed(_));
    assert_eq!(file(&temp), before);
}

#[test]
fn an_unfinished_seal_takes_no_other_seal_and_no_rest() {
    let (temp, dir, start) = serving();
    let who = start.identity();
    let refused = dir.finish_seal(&who, id(1000), sealed(1000), id(1001));
    assert_refused!(refused, RecordError::NoSuchSeal);
    // An open seal alone takes no other seal and no rest.
    dir.open_seal(&who, id(1000), &new_write(1001)).unwrap();
    let refused = dir.open_seal(&who, id(1000), &new_write(1002));
    assert_refused!(refused, RecordError::SealUnfinished);
    let refused = dir.rest(&who, id(1000));
    assert_refused!(refused, RecordError::SealUnfinished);
    dir.begin_seal(&who, id(1000), coming(1001)).unwrap();
    let before = file(&temp);
    let refused = dir.finish_seal(&who, id(1000), sealed(1000), id(1002));
    assert_refused!(refused, RecordError::NoSuchSeal);
    let refused = dir.open_seal(&who, id(1000), &new_write(1002));
    assert_refused!(refused, RecordError::SealUnfinished);
    let refused = dir.rest(&who, id(1000));
    assert_refused!(refused, RecordError::SealUnfinished);
    assert_eq!(file(&temp), before);
}

#[test]
fn a_dropped_seal_leaves_the_write_file_and_a_failed_record_keeps_the_seal() {
    let (temp, dir, start) = serving();
    let who = start.identity();
    dir.open_seal(&who, id(1000), &new_write(1001)).unwrap();
    dir.begin_seal(&who, id(1000), coming(1001)).unwrap();
    dir.drop_seal(&who, id(1000)).unwrap();
    let mut open = start.clone();
    open.held_seal = Some(id(1001));
    assert_eq!(dir.read(BOOT).unwrap(), Some(open));
    let before = file(&temp);
    dir.drop_seal(&who, id(1000)).unwrap();
    assert_eq!(file(&temp), before);

    dir.begin_seal(&who, id(1000), coming(1001)).unwrap();
    let failed = Phase::Failed(FailReason::SealFailed);
    dir.set_phase(&who, failed).unwrap();
    let there = dir.read(BOOT).unwrap().unwrap();
    assert_eq!(there.phase, failed);
    assert_eq!(there.coming_write, Some(coming(1001)));
    let before = file(&temp);
    let refused = dir.drop_seal(&who, id(1000));
    assert_refused!(refused, RecordError::VolumeFailed(FailReason::SealFailed));
    assert_eq!(file(&temp), before);
}

#[test]
fn an_unknown_digest_is_given_once() {
    let (temp, dir) = with(&record(1));
    let start = record(1);
    dir.set_phase(&start.identity(), Phase::Serving).unwrap();
    let who = start.identity();
    let mut unknown = sealed(1000);
    unknown.local.digest = None;
    begin(&dir, &who, 1000, 1001).unwrap();
    dir.finish_seal(&who, id(1000), unknown, id(1001)).unwrap();
    dir.close_seal(&who, id(1001)).unwrap();
    let before = file(&temp);
    let empty = dir.set_layer_digest(&who, id(1000), "");
    assert_refused!(empty, RecordError::Invalid(Check::Digest));
    let none = dir.set_layer_digest(&who, id(9999), &"a".repeat(64));
    assert_refused!(none, RecordError::NoLayer);
    let mut other_serve = who;
    other_serve.owner_tag += 1;
    let refused = dir.set_layer_digest(&other_serve, id(1000), &"a".repeat(64));
    assert_refused!(refused, RecordError::OtherOwner);
    assert_eq!(file(&temp), before);

    dir.set_layer_digest(&who, id(1000), &"a".repeat(64))
        .unwrap();
    let before = file(&temp);
    dir.set_layer_digest(&who, id(1000), &"a".repeat(64))
        .unwrap();
    let refused = dir.set_layer_digest(&who, id(1000), &"b".repeat(64));
    assert_refused!(refused, RecordError::LayerDiffers);
    assert_eq!(file(&temp), before);
}

#[test]
fn a_record_with_no_serve_counter_is_not_written() {
    let (temp, dir) = open();
    let mut none = record(1);
    none.serve_counter = 0;
    assert_refused!(dir.create(&none), RecordError::Invalid(Check::ServeCounter));
    assert_eq!(names(&temp), [""; 0]);
}

#[test]
fn an_attach_takes_only_a_higher_serve_counter() {
    let (temp, dir, old) = rested(1);
    let before = file(&temp);
    for asked in [old.serve_counter, old.serve_counter - 1] {
        let mut new = attached(&old);
        new.serve_counter = asked;
        let stored = old.serve_counter;
        let refused = attach_to(&temp, &dir, &old, new);
        assert!(
            matches!(
                refused,
                Err(RecordError::ServeCounterNotHigher { stored: s, asked: a })
                    if s == stored && a == asked
            ),
            "{refused:?}"
        );
        assert_eq!(file(&temp), before);
    }
}

/// A record as the format before `serve_counter` wrote it.
const OLDER: &str = concat!(
    r#"{"version":1,"boot_id":"boot-a","volume_id":"volume-a","holder":"holder-a","#,
    r#""bind_counter":7,"list_version":3,"node_counter":5,"layers":[],"write":"#,
    r#"{"id":"00000000-0000-0000-0000-0000000003e8","parent":null,"#,
    r#""data":"write.data","index":"write.index"},"#,
    r#""device_id":9,"owner_tag":11,"phase":"starting","recoveries":[]}"#,
);

/// A record of a later format, with a field that this one lacks.
const NEWER: &str = concat!(
    r#"{"version":3,"boot_id":"boot-a","volume_id":"volume-a","holder":"holder-a","#,
    r#""bind_counter":7,"list_version":3,"node_counter":5,"serve_counter":4,"layers":[],"write":"#,
    r#"{"id":"00000000-0000-0000-0000-0000000003e8","parent":null,"#,
    r#""data":"write.data","index":"write.index"},"#,
    r#""device_id":9,"owner_tag":11,"phase":"starting","a_later_field":true,"recoveries":[]}"#,
);

#[test]
fn a_record_of_another_format_is_refused_by_its_number_by_every_write() {
    for (found, text) in [(1, OLDER), (3, NEWER)] {
        for name in [RECORD_FILE, RECORD_DELETED_FILE] {
            let (temp, dir) = open();
            let path = temp.path().join(name);
            std::fs::write(&path, text).unwrap();
            let inode = std::fs::metadata(&path).unwrap().ino();
            let start = record(1);
            let who = &start.identity();
            let (file, new, seal) = (id(1000), next(2000), id(2000));
            let attach = || Replace::Attach(record(1));
            let layer = id(1);
            let calls = [
                ("create", dir.create(&start)),
                ("set_phase", dir.set_phase(who, Phase::Stopping)),
                ("set_flushed_at_stop", dir.set_flushed_at_stop(who)),
                ("start_again", dir.start_again(who, 1)),
                ("rest", dir.rest(who, file)),
                ("replace", dir.replace(who, attach()).map(drop)),
                ("check_replace", dir.check_replace(who, attach())),
                ("set_list_version", dir.set_list_version(who, 9)),
                ("set_file_system_made", dir.set_file_system_made(who)),
                ("set_layer_key", dir.set_layer_key(who, layer, "key")),
                ("set_layer_stored", dir.set_layer_stored(who, layer, "key")),
                (
                    "set_layer_digest",
                    dir.set_layer_digest(who, layer, "digest"),
                ),
                ("note_recovery", dir.note_recovery(who, 1).map(drop)),
                ("open_seal", dir.open_seal(who, file, &new)),
                ("begin_seal", dir.begin_seal(who, file, coming(2000))),
                (
                    "finish_seal",
                    dir.finish_seal(who, file, sealed(1000), seal),
                ),
                ("drop_seal", dir.drop_seal(who, file)),
                ("may_go_on", dir.may_go_on(who, seal)),
                ("close_seal", dir.close_seal(who, seal)),
                ("mark_deleted", dir.mark_deleted(who)),
                ("remove_write_file", dir.remove_write_file(who)),
                ("remove", dir.remove(who)),
            ];
            for (call, answer) in calls {
                assert!(
                    matches!(answer, Err(RecordError::UnsupportedVersion { found: it }) if it == found),
                    "{call} on version {found} in {name}: {answer:?}"
                );
            }
            assert_eq!(std::fs::read(&path).unwrap(), text.as_bytes());
            assert_eq!(std::fs::metadata(&path).unwrap().ino(), inode);
            let mut there = [LOCK_FILE, name];
            there.sort_unstable();
            assert_eq!(names(&temp), there);
        }
    }
}

#[test]
fn a_record_with_a_seal_that_has_not_ended_is_not_started_again() {
    for coming in [false, true] {
        let (temp, dir, start) = serving();
        let who = &start.identity();
        match coming {
            true => begin(&dir, who, 1000, 2000).unwrap(),
            false => dir.open_seal(who, id(1000), &new_write(2000)).unwrap(),
        }
        dir.set_phase(who, Phase::Stopping).unwrap();
        let before = file(&temp);
        assert_refused!(dir.start_again(who, 5), RecordError::SealUnfinished);
        assert_eq!(file(&temp), before);
    }
}

#[test]
fn a_running_sync_of_a_cut_is_written_and_a_record_without_it_reads_as_before() {
    let (temp, dir, start) = serving();
    let who = start.identity();
    let none = dir.set_seal_syncing(&who, id(1000), true);
    assert_refused!(none, RecordError::NoSuchSeal);
    dir.open_seal(&who, id(1000), &new_write(1001)).unwrap();
    dir.begin_seal(&who, id(1000), coming(1001)).unwrap();
    let before = file(&temp);
    dir.set_seal_syncing(&who, id(1000), true).unwrap();
    assert!(
        dir.read(BOOT)
            .unwrap()
            .unwrap()
            .coming_write
            .unwrap()
            .syncing
    );
    dir.set_seal_syncing(&who, id(1000), false).unwrap();
    // The same bytes as before the field was there.
    assert_eq!(file(&temp).0, before.0);
}
