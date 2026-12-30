use std::os::unix::fs::symlink;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering as Atomic};
use std::sync::{Arc, Mutex, MutexGuard};

use serde_json::json;

use super::*;

const ATTACH: &str = "attach";

fn input() -> Value {
    json!({"slot": 1, "path": "/mnt/data"})
}

/// The attach command of an operation.
fn command<'a>(counter: u64, operation_id: &'a str, input: &'a Value) -> Command<'a> {
    Command {
        counter,
        operation_id,
        step: ATTACH,
        input,
    }
}

/// The record of the volume in `directory`, as a node that just started
/// sees it. It holds the volume's lock until it is dropped.
fn node(directory: &Path) -> OperationRecord<RecordFile> {
    OperationRecord::new(RecordFile::lock(directory).unwrap())
}

fn names(directory: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

fn bytes(directory: &Path) -> Vec<u8> {
    fs::read(directory.join(RECORD_FILE)).unwrap()
}

/// The highest counter on disk, as it is written.
fn counter(directory: &Path) -> String {
    fs::read_to_string(directory.join(COUNTER_FILE)).unwrap()
}

fn on_disk(directory: &Path) -> Value {
    serde_json::from_slice(&bytes(directory)).unwrap()
}

/// A refusal in words, so that a table can hold it.
fn refusal(error: &RecordError) -> String {
    match error {
        RecordError::Stale { counter, recorded } => format!("stale {counter} below {recorded}"),
        RecordError::Reused => "reused".to_owned(),
        RecordError::NotBegun => "not begun".to_owned(),
        RecordError::NoVolume => "no volume".to_owned(),
        RecordError::Unreadable(_) => "unreadable".to_owned(),
        RecordError::Write(_) => "write".to_owned(),
    }
}

#[test]
fn a_new_command_is_on_disk_when_begin_returns() {
    let volume = tempfile::tempdir().unwrap();
    let input = input();

    let begin = node(volume.path()).begin(&command(41, "mount-1", &input));

    assert_eq!(begin.unwrap(), Begin::New);
    assert_eq!(names(volume.path()), [COUNTER_FILE, RECORD_FILE]);
    assert_eq!(counter(volume.path()), "41\n");
    assert_eq!(
        on_disk(volume.path()),
        json!({
            "counter": 41,
            "operation_id": "mount-1",
            "steps": {"attach": {
                "input": {"slot": 1, "path": "/mnt/data"},
                "progress": "started",
            }},
        })
    );
}

#[test]
fn a_repeated_command_gets_its_outcome_after_a_restart_and_nothing_is_written() {
    // `null` is an outcome too, and not the same as no outcome.
    for outcome in [json!({"attached": true}), Value::Null] {
        let volume = tempfile::tempdir().unwrap();
        let input = input();
        let first = command(41, "mount-1", &input);
        let mut record = node(volume.path());
        assert_eq!(record.begin(&first).unwrap(), Begin::New);
        record.finish("mount-1", ATTACH, &outcome).unwrap();
        let written = bytes(volume.path());
        drop(record);

        let again = node(volume.path()).begin(&first);

        assert_eq!(again.unwrap(), Begin::Finished(outcome));
        assert_eq!(bytes(volume.path()), written);
        assert_eq!(names(volume.path()), [COUNTER_FILE, RECORD_FILE]);
        assert_eq!(counter(volume.path()), "41\n");
    }
}

#[test]
fn a_command_without_an_outcome_answers_unfinished_and_stays_so() {
    let volume = tempfile::tempdir().unwrap();
    let input = input();
    let first = command(41, "mount-1", &input);
    assert_eq!(node(volume.path()).begin(&first).unwrap(), Begin::New);
    let written = bytes(volume.path());

    // The node stopped before the outcome. It starts again, twice.
    for _ in 0..2 {
        assert_eq!(
            node(volume.path()).begin(&first).unwrap(),
            Begin::Unfinished
        );
    }

    assert_eq!(bytes(volume.path()), written);
}

#[test]
fn a_command_that_is_not_the_recorded_one_is_refused_and_the_record_stays() {
    let recorded = input();
    let other = json!({"slot": 2, "path": "/mnt/data"});
    let rows = [
        (
            "an older operation",
            command(40, "mount-0", &recorded),
            "stale 40 below 41",
        ),
        (
            "the recorded operation under an older counter",
            command(40, "mount-1", &recorded),
            "stale 40 below 41",
        ),
        (
            "another operation under the recorded counter",
            command(41, "mount-2", &recorded),
            "reused",
        ),
        (
            "the recorded command with other input",
            command(41, "mount-1", &other),
            "reused",
        ),
    ];
    // The record refuses in the same way with and without an outcome.
    for finished in [false, true] {
        for (name, refused, expected) in &rows {
            let volume = tempfile::tempdir().unwrap();
            let mut record = node(volume.path());
            record.begin(&command(41, "mount-1", &recorded)).unwrap();
            if finished {
                record
                    .finish("mount-1", ATTACH, &json!("attached"))
                    .unwrap();
            }
            let written = bytes(volume.path());
            drop(record);

            let error = node(volume.path()).begin(refused).unwrap_err();

            assert_eq!(refusal(&error), *expected, "{name}, finished={finished}");
            assert_eq!(bytes(volume.path()), written, "{name}");
            assert_eq!(names(volume.path()), [COUNTER_FILE, RECORD_FILE], "{name}");
            assert_eq!(counter(volume.path()), "41\n", "{name}");
        }
    }
}

#[test]
fn a_newer_operation_replaces_the_record_and_the_older_one_is_stale() {
    let volume = tempfile::tempdir().unwrap();
    let attach = input();
    let detach = json!({"attach_operation_id": "mount-1"});
    let mut record = node(volume.path());
    record.begin(&command(41, "mount-1", &attach)).unwrap();
    let cleanup = Command {
        counter: 42,
        operation_id: "cleanup-1",
        step: "detach",
        input: &detach,
    };

    // The attach has no outcome. The detach that cleans up after it is new
    // all the same.
    let begin = record.begin(&cleanup);

    assert_eq!(begin.unwrap(), Begin::New);
    assert_eq!(
        on_disk(volume.path()),
        json!({
            "counter": 42,
            "operation_id": "cleanup-1",
            "steps": {"detach": {
                "input": {"attach_operation_id": "mount-1"},
                "progress": "started",
            }},
        })
    );
    let error = record.begin(&command(41, "mount-1", &attach)).unwrap_err();
    assert_eq!(refusal(&error), "stale 41 below 42");
    assert_eq!(counter(volume.path()), "42\n");
}

#[test]
fn a_newer_counter_is_a_new_command_also_under_the_recorded_operation_id() {
    let volume = tempfile::tempdir().unwrap();
    let attach = input();
    let detach = json!({"attach_operation_id": "mount-1"});
    let mut record = node(volume.path());
    record.begin(&command(41, "mount-1", &attach)).unwrap();
    record
        .finish("mount-1", ATTACH, &json!("mount_failed"))
        .unwrap();

    // The cleanup of the mount: its operation ID, a raised counter.
    let cleanup = Command {
        counter: 42,
        operation_id: "mount-1",
        step: "detach",
        input: &detach,
    };
    assert_eq!(record.begin(&cleanup).unwrap(), Begin::New);
    assert_eq!(counter(volume.path()), "42\n");
    assert_eq!(
        on_disk(volume.path()),
        json!({
            "counter": 42,
            "operation_id": "mount-1",
            "steps": {"detach": {
                "input": {"attach_operation_id": "mount-1"},
                "progress": "started",
            }},
        })
    );

    // The attach is not a repeat any more: its counter is the older one.
    let error = record.begin(&command(41, "mount-1", &attach)).unwrap_err();
    assert_eq!(refusal(&error), "stale 41 below 42");
    // The cleanup is: the same ID, counter and kind.
    assert_eq!(record.begin(&cleanup).unwrap(), Begin::Unfinished);
    // The same kind under the next counter is new again, with its answer
    // still to come.
    record
        .finish("mount-1", "detach", &json!("unmount_failed"))
        .unwrap();
    let second_pass = Command {
        counter: 43,
        ..cleanup
    };
    assert_eq!(record.begin(&second_pass).unwrap(), Begin::New);
    assert_eq!(
        on_disk(volume.path()).pointer("/steps/detach/progress"),
        Some(&json!("started"))
    );
}

#[test]
fn the_counter_of_a_refused_command_is_kept_and_the_operation_stays() {
    let volume = tempfile::tempdir().unwrap();
    let input = input();
    let mut record = node(volume.path());
    assert_eq!(record.highest_counter().unwrap(), 0);

    // A volume with no operation yet: the counter alone is written.
    record.saw(7).unwrap();
    assert_eq!(names(volume.path()), [COUNTER_FILE]);
    assert_eq!(counter(volume.path()), "7\n");
    assert_eq!(record.highest_counter().unwrap(), 7);
    let older = record.begin(&command(6, "mount-0", &input)).unwrap_err();
    assert_eq!(refusal(&older), "stale 6 below 7");
    assert_eq!(names(volume.path()), [COUNTER_FILE]);

    // A counter that is not above the highest writes nothing.
    let written = fs::metadata(volume.path().join(COUNTER_FILE))
        .unwrap()
        .modified()
        .unwrap();
    record.saw(7).unwrap();
    record.saw(5).unwrap();
    let after = fs::metadata(volume.path().join(COUNTER_FILE))
        .unwrap()
        .modified()
        .unwrap();
    assert_eq!(after, written);
    assert_eq!(counter(volume.path()), "7\n");

    // With an operation: the counter goes up and the operation stays.
    assert_eq!(
        record.begin(&command(8, "mount-1", &input)).unwrap(),
        Begin::New
    );
    record
        .finish("mount-1", ATTACH, &json!("attached"))
        .unwrap();
    let operation = bytes(volume.path());
    record.saw(9).unwrap();
    assert_eq!(counter(volume.path()), "9\n");
    assert_eq!(bytes(volume.path()), operation);
    drop(record);

    // After a restart the operation is below the highest counter: it is no
    // repeat any more, and a command under the highest counter is new.
    let mut record = node(volume.path());
    assert_eq!(record.highest_counter().unwrap(), 9);
    let replaced = record.begin(&command(8, "mount-1", &input)).unwrap_err();
    assert_eq!(refusal(&replaced), "stale 8 below 9");
    assert_eq!(bytes(volume.path()), operation);
    assert_eq!(
        record.begin(&command(9, "cleanup-1", &input)).unwrap(),
        Begin::New
    );
}

#[test]
fn a_counter_that_cannot_be_read_refuses_each_command_and_stays() {
    let input = input();
    for written in ["", "nine", "-1", "9 9"] {
        let volume = tempfile::tempdir().unwrap();
        fs::write(volume.path().join(COUNTER_FILE), written).unwrap();
        let mut record = node(volume.path());

        let begin = record.begin(&command(42, "mount-2", &input));
        let check = record.check(&command(42, "mount-2", &input));
        let saw = record.saw(42);
        let highest = record.highest_counter();

        assert_eq!(refusal(&begin.unwrap_err()), "unreadable", "{written:?}");
        assert_eq!(refusal(&check.unwrap_err()), "unreadable", "{written:?}");
        assert_eq!(refusal(&saw.unwrap_err()), "unreadable", "{written:?}");
        assert_eq!(refusal(&highest.unwrap_err()), "unreadable", "{written:?}");
        assert_eq!(counter(volume.path()), written);
        assert_eq!(names(volume.path()), [COUNTER_FILE]);
    }
}

#[test]
fn an_operation_without_the_counters_file_still_refuses_older_commands() {
    let volume = tempfile::tempdir().unwrap();
    let input = input();
    let mut record = node(volume.path());
    record.begin(&command(41, "mount-1", &input)).unwrap();
    fs::remove_file(volume.path().join(COUNTER_FILE)).unwrap();

    assert_eq!(record.highest_counter().unwrap(), 41);
    let older = record.begin(&command(40, "mount-0", &input)).unwrap_err();
    assert_eq!(refusal(&older), "stale 40 below 41");
    assert_eq!(
        record.begin(&command(41, "mount-1", &input)).unwrap(),
        Begin::Unfinished
    );
    assert_eq!(names(volume.path()), [RECORD_FILE]);
}

#[test]
fn each_step_of_one_operation_has_its_own_outcome_under_the_one_counter() {
    let volume = tempfile::tempdir().unwrap();
    let uuid = json!({"filesystem_uuid": "0b0e5c8a-7a51-4c0e-9d59-3d1f6a2b4c11"});
    let attach = input();
    let format = Command {
        counter: 41,
        operation_id: "mount-1",
        step: "make_filesystem",
        input: &uuid,
    };
    let mut record = node(volume.path());
    assert_eq!(record.begin(&format).unwrap(), Begin::New);
    record
        .finish("mount-1", "make_filesystem", &json!("made"))
        .unwrap();
    // It is the last command of the operation, so it is answered.
    assert_eq!(
        record.begin(&format).unwrap(),
        Begin::Finished(json!("made"))
    );

    // The second command of the operation, under the same counter.
    let begin = record.begin(&command(41, "mount-1", &attach));

    assert_eq!(begin.unwrap(), Begin::New);
    drop(record);
    let mut restarted = node(volume.path());
    // The first command is not the last one now. The record keeps its
    // outcome, and that is no answer.
    assert_eq!(refusal(&restarted.begin(&format).unwrap_err()), "reused");
    assert_eq!(
        restarted.begin(&command(41, "mount-1", &attach)).unwrap(),
        Begin::Unfinished
    );
    // An outcome goes to its own step.
    restarted
        .finish("mount-1", ATTACH, &json!("attached"))
        .unwrap();
    assert_eq!(
        on_disk(volume.path()).pointer("/steps/make_filesystem/progress"),
        Some(&json!({"finished": "made"}))
    );
    assert_eq!(
        on_disk(volume.path()).pointer("/steps/attach/progress"),
        Some(&json!({"finished": "attached"}))
    );
    // A step is one command: other input under its name is refused.
    let other = Command {
        input: &uuid,
        ..command(41, "mount-1", &attach)
    };
    assert_eq!(refusal(&restarted.begin(&other).unwrap_err()), "reused");
}

#[test]
fn only_the_command_that_began_last_is_answered_from_the_record() {
    let attach = input();
    let nothing = json!({});
    // The detach after the attach, without an outcome and with one.
    for finished in [false, true] {
        let volume = tempfile::tempdir().unwrap();
        let mut record = node(volume.path());
        let attached = command(41, "mount-1", &attach);
        record.begin(&attached).unwrap();
        record
            .finish("mount-1", ATTACH, &json!("attached"))
            .unwrap();
        let detach = Command {
            step: "detach",
            ..command(41, "mount-1", &nothing)
        };
        assert_eq!(record.begin(&detach).unwrap(), Begin::New);
        if finished {
            record
                .finish("mount-1", "detach", &json!("detached"))
                .unwrap();
        }
        let before = bytes(volume.path());
        let name = format!("finished={finished}");

        // The attach has an outcome in the record. It is not the answer.
        let checked = record.check(&attached).unwrap_err();
        let begun = record.begin(&attached).unwrap_err();
        assert_eq!(refusal(&checked), "reused", "{name}");
        assert_eq!(refusal(&begun), "reused", "{name}");
        // No command that is before a detach joins after it.
        let early = Command {
            step: "make_filesystem",
            ..command(41, "mount-1", &nothing)
        };
        let begun = record.begin(&early).unwrap_err();
        assert_eq!(refusal(&begun), "reused", "{name}");
        assert_eq!(bytes(volume.path()), before, "{name}");

        // The detach is the command that is answered.
        let expected = if finished {
            Begin::Finished(json!("detached"))
        } else {
            Begin::Unfinished
        };
        assert_eq!(record.begin(&detach).unwrap(), expected, "{name}");
        assert_eq!(bytes(volume.path()), before, "{name}");
    }
}

#[test]
fn an_operation_with_no_command_in_the_record_takes_its_first() {
    let volume = tempfile::tempdir().unwrap();
    let empty = br#"{"counter":41,"operation_id":"mount-1","steps":{}}"#;
    fs::write(volume.path().join(RECORD_FILE), empty).unwrap();
    let input = input();

    let begin = node(volume.path()).begin(&command(41, "mount-1", &input));

    assert_eq!(begin.unwrap(), Begin::New);
    assert_eq!(
        on_disk(volume.path()).pointer("/steps/attach/progress"),
        Some(&json!("started"))
    );
}

#[test]
fn a_volume_the_node_never_held_is_refused_and_nothing_is_made() {
    let root = tempfile::tempdir().unwrap();
    let input = input();
    let directory = root.path().join("volume-1");

    // No directory, so nothing to open and nothing to lock.
    let opened = RecordFile::lock(&directory);
    assert!(matches!(opened, Err(StoreError::NoVolume)));
    assert_eq!(names(root.path()), [""; 0]);

    // A directory that goes away under a command: the same answer.
    fs::create_dir(&directory).unwrap();
    let mut record = node(&directory);
    fs::remove_dir(&directory).unwrap();

    let begin = record.begin(&command(1, "mount-1", &input));
    let finish = record.finish("mount-1", ATTACH, &json!("attached"));
    let saw = record.saw(1);

    assert_eq!(refusal(&begin.unwrap_err()), "no volume");
    assert_eq!(refusal(&finish.unwrap_err()), "no volume");
    assert_eq!(refusal(&saw.unwrap_err()), "no volume");
    assert_eq!(names(root.path()), [""; 0]);
}

#[test]
fn a_second_opener_of_a_volume_waits_until_the_first_is_gone() {
    let volume = tempfile::tempdir().unwrap();
    let input = input();
    let mut first = node(volume.path());
    assert_eq!(
        first.begin(&command(41, "mount-1", &input)).unwrap(),
        Begin::New
    );

    // The same command comes again, on another thread, while the first run
    // is at work.
    let (answer, answered) = std::sync::mpsc::channel();
    let directory = volume.path().to_owned();
    let same_input = input.clone();
    let second = std::thread::spawn(move || {
        let begin = node(&directory).begin(&command(41, "mount-1", &same_input));
        answer.send(begin).unwrap();
    });
    let early = answered.recv_timeout(std::time::Duration::from_millis(200));
    assert!(early.is_err(), "the second opener did not wait");

    first.finish("mount-1", ATTACH, &json!("attached")).unwrap();
    drop(first);

    // It sees the whole first run: the outcome, and not a run without one.
    let begin = answered
        .recv_timeout(std::time::Duration::from_secs(30))
        .unwrap();
    assert_eq!(begin.unwrap(), Begin::Finished(json!("attached")));
    second.join().unwrap();
}

#[test]
fn of_many_commands_at_once_for_one_volume_one_is_new() {
    const THREADS: usize = 16;
    // The race is short, so it runs many times.
    for round in 0..20 {
        let volume = tempfile::tempdir().unwrap();
        let start = Arc::new(std::sync::Barrier::new(THREADS));
        let threads: Vec<_> = (0..THREADS)
            .map(|number| {
                let directory = volume.path().to_owned();
                let start = start.clone();
                std::thread::spawn(move || {
                    let input = input();
                    let operation_id = format!("mount-{number}");
                    start.wait();
                    // Each is another operation under the one counter.
                    node(&directory)
                        .begin(&command(41, &operation_id, &input))
                        .map_err(|error| refusal(&error))
                })
            })
            .collect();
        let answers: Vec<_> = threads
            .into_iter()
            .map(|thread| thread.join().unwrap())
            .collect();

        let new: Vec<usize> = (0..THREADS)
            .filter(|number| answers[*number] == Ok(Begin::New))
            .collect();
        assert_eq!(new.len(), 1, "round {round}: {answers:?}");
        let refused = answers
            .iter()
            .filter(|answer| **answer == Err("reused".to_owned()))
            .count();
        assert_eq!(refused, THREADS - 1, "round {round}: {answers:?}");
        // The record is the winner's, whole.
        assert_eq!(
            on_disk(volume.path()),
            json!({
                "counter": 41,
                "operation_id": format!("mount-{}", new[0]),
                "steps": {"attach": {"input": input(), "progress": "started"}},
            })
        );
        assert_eq!(names(volume.path()), [COUNTER_FILE, RECORD_FILE]);
        assert_eq!(counter(volume.path()), "41\n");
    }
}

#[tokio::test]
async fn a_caller_that_goes_away_while_it_waits_takes_no_lock() {
    let volume = tempfile::tempdir().unwrap();
    let first = RecordFile::lock_async(volume.path()).await.unwrap();

    let waiting = RecordFile::lock_async(volume.path());
    let gone = tokio::time::timeout(std::time::Duration::from_millis(200), waiting).await;
    assert!(gone.is_err(), "the second opener did not wait");
    drop(first);

    // Neither the first nor the one that went away holds the volume now.
    let next = RecordFile::lock_async(volume.path());
    let next = tokio::time::timeout(std::time::Duration::from_secs(30), next).await;
    next.unwrap().unwrap();
}

#[test]
fn an_outcome_is_written_once_and_only_for_the_command_that_began() {
    let volume = tempfile::tempdir().unwrap();
    let input = input();
    let mut record = node(volume.path());

    // No command began.
    let none = record.finish("mount-1", ATTACH, &json!("attached"));
    assert_eq!(refusal(&none.unwrap_err()), "not begun");
    assert_eq!(names(volume.path()), [""; 0]);

    record.begin(&command(41, "mount-1", &input)).unwrap();
    let started = bytes(volume.path());

    // Another operation began, and another step of this one.
    let other = record.finish("mount-2", ATTACH, &json!("attached"));
    assert_eq!(refusal(&other.unwrap_err()), "not begun");
    let other = record.finish("mount-1", "detach", &json!("detached"));
    assert_eq!(refusal(&other.unwrap_err()), "not begun");
    assert_eq!(bytes(volume.path()), started);

    record
        .finish("mount-1", ATTACH, &json!("attached"))
        .unwrap();

    // The outcome is written.
    let twice = record.finish("mount-1", ATTACH, &json!("mount_failed"));
    assert_eq!(refusal(&twice.unwrap_err()), "not begun");
    assert_eq!(
        record.begin(&command(41, "mount-1", &input)).unwrap(),
        Begin::Finished(json!("attached"))
    );
}

#[test]
fn a_record_that_is_not_a_record_refuses_each_command_and_stays() {
    let input = input();
    let cut_short = b"{\"counter\":41,".as_slice();
    let unknown_field =
        br#"{"counter":41,"operation_id":"mount-1","steps":{},"more":1}"#.as_slice();
    for written in [cut_short, unknown_field] {
        let volume = tempfile::tempdir().unwrap();
        fs::write(volume.path().join(RECORD_FILE), written).unwrap();
        let mut record = node(volume.path());

        let begin = record.begin(&command(42, "mount-2", &input));
        let finish = record.finish("mount-1", ATTACH, &json!("attached"));

        assert_eq!(refusal(&begin.unwrap_err()), "unreadable");
        assert_eq!(refusal(&finish.unwrap_err()), "unreadable");
        assert_eq!(bytes(volume.path()), written);
        assert_eq!(names(volume.path()), [RECORD_FILE]);
    }
}

#[test]
fn a_record_that_cannot_be_read_is_not_a_missing_record_and_stays() {
    let input = input();
    // Under the record's name is something that no read gives bytes for: a
    // directory, and a link to itself.
    for is_directory in [true, false] {
        let volume = tempfile::tempdir().unwrap();
        let path = volume.path().join(RECORD_FILE);
        if is_directory {
            fs::create_dir(&path).unwrap();
        } else {
            symlink(RECORD_FILE, &path).unwrap();
        }
        let mut record = node(volume.path());

        let begin = record.begin(&command(42, "mount-2", &input));
        let finish = record.finish("mount-2", ATTACH, &json!("attached"));

        let name = format!("is_directory={is_directory}");
        assert_eq!(refusal(&begin.unwrap_err()), "unreadable", "{name}");
        assert_eq!(refusal(&finish.unwrap_err()), "unreadable", "{name}");
        // Nothing was written, and what was under the name is still there.
        assert_eq!(names(volume.path()), [RECORD_FILE], "{name}");
        let kind = fs::symlink_metadata(&path).unwrap().file_type();
        assert_eq!(kind.is_dir(), is_directory, "{name}");
        assert_eq!(kind.is_symlink(), !is_directory, "{name}");
    }
}

#[test]
fn a_file_where_the_volumes_directory_should_be_refuses_each_command_and_stays() {
    let root = tempfile::tempdir().unwrap();
    let input = input();
    let path = root.path().join("volume");
    fs::write(&path, b"not a directory").unwrap();
    let mut record = node(&path);

    let begin = record.begin(&command(1, "mount-1", &input));
    let finish = record.finish("mount-1", ATTACH, &json!("attached"));

    assert_eq!(refusal(&begin.unwrap_err()), "unreadable");
    assert_eq!(refusal(&finish.unwrap_err()), "unreadable");
    assert_eq!(fs::read(&path).unwrap(), b"not a directory");
    assert_eq!(names(root.path()), ["volume"]);
}

#[test]
fn a_link_under_the_name_of_a_cut_write_is_not_followed() {
    let input = input();
    // The link is under the name of either file that the node keeps. It
    // points at a file outside the volume's directory, and at a name that is
    // not there.
    let cases = [
        (Kept::Operation, true),
        (Kept::Operation, false),
        (Kept::Counter, true),
        (Kept::Counter, false),
    ];
    for (kept, target_is_there) in cases {
        let root = tempfile::tempdir().unwrap();
        let volume = root.path().join("volume");
        fs::create_dir(&volume).unwrap();
        let outside = root.path().join("outside");
        if target_is_there {
            fs::write(&outside, b"not the node's").unwrap();
        }
        symlink(&outside, volume.join(kept.pending_name())).unwrap();
        let mut record = node(&volume);

        let begin = record.begin(&command(41, "mount-1", &input));

        let name = format!("{kept:?} target_is_there={target_is_there}");
        assert_eq!(begin.unwrap(), Begin::New, "{name}");
        // The file outside is as it was, and what the node keeps are files
        // of the volume's directory, not the link.
        if target_is_there {
            assert_eq!(fs::read(&outside).unwrap(), b"not the node's", "{name}");
        } else {
            assert!(!outside.exists(), "{name}");
        }
        assert_eq!(names(&volume), [COUNTER_FILE, RECORD_FILE], "{name}");
        for file in [COUNTER_FILE, RECORD_FILE] {
            let kind = fs::symlink_metadata(volume.join(file)).unwrap().file_type();
            assert!(kind.is_file(), "{name} {file}");
        }
        assert_eq!(on_disk(&volume).get("counter"), Some(&json!(41)), "{name}");
        assert_eq!(counter(&volume), "41\n", "{name}");
    }
}

#[test]
fn a_write_that_a_crash_cut_short_does_not_stand_in_for_the_record() {
    let input = input();
    // What a crash between the write and the rename leaves: with no record
    // before it, and with one.
    for before in [false, true] {
        let volume = tempfile::tempdir().unwrap();
        if before {
            let mut record = node(volume.path());
            record.begin(&command(41, "mount-1", &input)).unwrap();
            record
                .finish("mount-1", ATTACH, &json!("attached"))
                .unwrap();
        }
        let leftover = Kept::Operation.pending_name();
        fs::write(volume.path().join(leftover), b"{\"counter\":43,").unwrap();
        // The same for the counter: a leftover is not the counter.
        let leftover = Kept::Counter.pending_name();
        fs::write(volume.path().join(leftover), b"99").unwrap();

        // The record is the one from before the crash.
        let mut record = node(volume.path());
        let expected = if before {
            Begin::Finished(json!("attached"))
        } else {
            Begin::New
        };
        assert_eq!(
            record.begin(&command(41, "mount-1", &input)).unwrap(),
            expected,
            "before={before}"
        );

        // The next write takes the leftover away.
        let detach = json!({});
        let next = Command {
            counter: 42,
            operation_id: "cleanup-1",
            step: "detach",
            input: &detach,
        };
        assert_eq!(record.begin(&next).unwrap(), Begin::New);
        assert_eq!(names(volume.path()), [COUNTER_FILE, RECORD_FILE]);
        assert_eq!(on_disk(volume.path()).get("counter"), Some(&json!(42)));
        assert_eq!(counter(volume.path()), "42\n");
    }
}

/// A store that keeps the bytes in memory. It can refuse a write of the
/// operation, of the counter and of the mark, or fail one after the value
/// is in, and it can refuse a sync.
#[derive(Clone, Default)]
struct Memory {
    bytes: Arc<Mutex<Option<Vec<u8>>>>,
    counter: Arc<Mutex<Option<Vec<u8>>>>,
    // Each write that was asked for, in order.
    order: Arc<Mutex<Vec<Kept>>>,
    writes: Arc<AtomicU32>,
    full: Arc<AtomicBool>,
    fails_late: Arc<AtomicBool>,
    counter_full: Arc<AtomicBool>,
    attached_once: Arc<AtomicBool>,
    // The writes of the mark that were asked for.
    marks: Arc<AtomicU32>,
    mark_full: Arc<AtomicBool>,
    counter_fails_late: Arc<AtomicBool>,
    mark_fails_late: Arc<AtomicBool>,
    // The syncs that were asked for.
    syncs: Arc<AtomicU32>,
    sync_fails: Arc<AtomicBool>,
}

impl Memory {
    fn bytes(&self) -> MutexGuard<'_, Option<Vec<u8>>> {
        self.bytes.lock().unwrap()
    }

    /// The writes of the operation that were asked for.
    fn writes(&self) -> u32 {
        self.writes.load(Atomic::SeqCst)
    }

    fn counter_bytes(&self) -> MutexGuard<'_, Option<Vec<u8>>> {
        self.counter.lock().unwrap()
    }

    fn counter(&self) -> Option<String> {
        let counter = self.counter_bytes().clone();
        counter.map(|bytes| String::from_utf8(bytes).unwrap())
    }

    fn asked(&self, kept: Kept) {
        self.order.lock().unwrap().push(kept);
    }

    /// The writes that were asked for since the last call, in order.
    fn order(&self) -> Vec<Kept> {
        std::mem::take(&mut *self.order.lock().unwrap())
    }
}

impl RecordStore for Memory {
    fn read(&self, kept: Kept) -> Result<Option<Vec<u8>>, StoreError> {
        Ok(match kept {
            Kept::Operation => self.bytes().clone(),
            Kept::Counter => self.counter_bytes().clone(),
        })
    }

    fn write(&mut self, kept: Kept, bytes: &[u8]) -> Result<(), StoreError> {
        self.asked(kept);
        if kept == Kept::Counter {
            if self.counter_full.load(Atomic::SeqCst) {
                return Err(io::Error::from(io::ErrorKind::StorageFull).into());
            }
            *self.counter_bytes() = Some(bytes.to_vec());
            if self.counter_fails_late.load(Atomic::SeqCst) {
                return Err(io::Error::other("the directory did not sync").into());
            }
            return Ok(());
        }
        self.writes.fetch_add(1, Atomic::SeqCst);
        if self.full.load(Atomic::SeqCst) {
            return Err(io::Error::from(io::ErrorKind::StorageFull).into());
        }
        *self.bytes() = Some(bytes.to_vec());
        if self.fails_late.load(Atomic::SeqCst) {
            return Err(io::Error::other("the directory did not sync").into());
        }
        Ok(())
    }

    fn attached_once(&self) -> Result<bool, StoreError> {
        Ok(self.attached_once.load(Atomic::SeqCst))
    }

    fn mark_attached_once(&mut self) -> Result<(), StoreError> {
        self.marks.fetch_add(1, Atomic::SeqCst);
        if self.mark_full.load(Atomic::SeqCst) {
            return Err(io::Error::from(io::ErrorKind::StorageFull).into());
        }
        self.attached_once.store(true, Atomic::SeqCst);
        if self.mark_fails_late.load(Atomic::SeqCst) {
            return Err(io::Error::other("the directory did not sync").into());
        }
        Ok(())
    }

    fn sync(&self) -> Result<(), StoreError> {
        self.syncs.fetch_add(1, Atomic::SeqCst);
        if self.sync_fails.load(Atomic::SeqCst) {
            return Err(io::Error::other("the directory did not sync").into());
        }
        Ok(())
    }
}

#[test]
fn a_volume_is_attached_once_from_its_mark_on_and_for_good() {
    let volume = tempfile::tempdir().unwrap();
    let input = input();
    let mut record = node(volume.path());
    assert!(!record.attached_once().unwrap());
    assert!(names(volume.path()).is_empty());

    record.mark_attached_once().unwrap();

    assert!(record.attached_once().unwrap());
    assert_eq!(names(volume.path()), [ATTACHED_ONCE_FILE]);
    let mark = volume.path().join(ATTACHED_ONCE_FILE);
    assert_eq!(fs::read(&mark).unwrap(), b"");

    // Each later operation and counter leaves it, and so does a node that
    // starts again.
    assert_eq!(
        record.begin(&command(41, "mount-1", &input)).unwrap(),
        Begin::New
    );
    record
        .finish("mount-1", ATTACH, &json!("attached"))
        .unwrap();
    record.saw(50).unwrap();
    drop(record);
    let mut record = node(volume.path());
    assert_eq!(
        record.begin(&command(51, "mount-2", &input)).unwrap(),
        Begin::New
    );
    assert!(record.attached_once().unwrap());
    assert_eq!(
        names(volume.path()),
        [ATTACHED_ONCE_FILE, COUNTER_FILE, RECORD_FILE]
    );
    assert_eq!(fs::read(&mark).unwrap(), b"");
}

#[test]
fn a_mark_is_written_once() {
    let store = Memory::default();
    let mut record = OperationRecord::new(store.clone());

    record.mark_attached_once().unwrap();
    record.mark_attached_once().unwrap();

    assert!(record.attached_once().unwrap());
    assert_eq!(store.marks.load(Atomic::SeqCst), 1);
    // The mark is no write of the operation or of the counter.
    assert_eq!(store.order(), []);

    // On disk the second mark leaves the file as it is.
    let volume = tempfile::tempdir().unwrap();
    let mut file = RecordFile::lock(volume.path()).unwrap();
    file.mark_attached_once().unwrap();
    let mark = volume.path().join(ATTACHED_ONCE_FILE);
    let first = fs::metadata(&mark).unwrap().modified().unwrap();
    file.mark_attached_once().unwrap();
    assert_eq!(fs::metadata(&mark).unwrap().modified().unwrap(), first);
    assert_eq!(names(volume.path()), [ATTACHED_ONCE_FILE]);
}

#[test]
fn a_mark_that_cannot_be_written_is_refused_and_the_volume_is_not_marked() {
    let store = Memory::default();
    let mut record = OperationRecord::new(store.clone());
    store.mark_full.store(true, Atomic::SeqCst);

    let marked = record.mark_attached_once();

    assert_eq!(refusal(&marked.unwrap_err()), "write");
    assert!(!record.attached_once().unwrap());
    assert_eq!(*store.bytes(), None);
    assert_eq!(store.counter(), None);
}

#[test]
fn a_volume_whose_directory_is_gone_has_no_mark_and_takes_none() {
    let root = tempfile::tempdir().unwrap();
    let directory = root.path().join("volume-1");
    fs::create_dir(&directory).unwrap();
    let mut record = node(&directory);
    fs::remove_dir(&directory).unwrap();

    assert_eq!(refusal(&record.attached_once().unwrap_err()), "no volume");
    assert_eq!(
        refusal(&record.mark_attached_once().unwrap_err()),
        "no volume"
    );

    // Nothing was made in its place.
    assert!(names(root.path()).is_empty());
}

#[test]
fn a_link_under_the_name_of_the_mark_counts_and_is_not_followed() {
    let root = tempfile::tempdir().unwrap();
    let directory = root.path().join("volume-1");
    fs::create_dir(&directory).unwrap();
    let outside = root.path().join("outside");
    fs::write(&outside, "kept").unwrap();
    symlink(&outside, directory.join(ATTACHED_ONCE_FILE)).unwrap();
    let mut file = RecordFile::lock(&directory).unwrap();

    // The store leaves the name and what it points at.
    assert!(file.attached_once().unwrap());
    file.mark_attached_once().unwrap();

    assert_eq!(fs::read_to_string(&outside).unwrap(), "kept");
    assert!(
        fs::symlink_metadata(directory.join(ATTACHED_ONCE_FILE))
            .unwrap()
            .file_type()
            .is_symlink()
    );
    assert_eq!(names(&directory), [ATTACHED_ONCE_FILE]);
}

#[test]
fn a_look_for_the_mark_that_fails_is_an_error_and_not_never_attached() {
    // The look fails with an error that is not "not found", and the
    // directory still opens: a file is where the volume's directory was.
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("volume-1");
    fs::write(&path, b"not a directory").unwrap();
    let file = RecordFile::lock(&path).unwrap();

    let looked = file.attached_once();

    assert!(
        matches!(&looked, Err(StoreError::Io(error)) if error.kind() != io::ErrorKind::NotFound),
        "{looked:?}"
    );
    // The node refuses on it, and so the mark too: neither says "never
    // attached".
    let mut record = OperationRecord::new(file);
    assert_eq!(refusal(&record.attached_once().unwrap_err()), "unreadable");
    assert_eq!(
        refusal(&record.mark_attached_once().unwrap_err()),
        "unreadable"
    );
    assert_eq!(fs::read(&path).unwrap(), b"not a directory");
    assert_eq!(names(root.path()), ["volume-1"]);
}

#[test]
fn a_mark_that_cannot_be_made_is_an_error_and_the_record_stays() {
    let root = tempfile::tempdir().unwrap();
    let directory = root.path().join("volume-1");
    fs::create_dir(&directory).unwrap();
    let input = input();
    let mut record = node(&directory);
    assert_eq!(
        record.begin(&command(41, "mount-1", &input)).unwrap(),
        Begin::New
    );
    drop(record);
    let (operation, highest) = (bytes(&directory), counter(&directory));
    let mut file = RecordFile::lock(&directory).unwrap();
    // The make of the mark fails with an error that is not "already
    // exists", and the directory still opens: the volume's directory went
    // to another name, and a file is under its own.
    let moved = root.path().join("moved");
    fs::rename(&directory, &moved).unwrap();
    fs::write(&directory, b"not a directory").unwrap();

    let marked = file.mark_attached_once();

    assert!(
        matches!(&marked, Err(StoreError::Io(error)) if error.kind() != io::ErrorKind::AlreadyExists),
        "{marked:?}"
    );
    // No mark was made, and the operation and the counter are as they were.
    assert_eq!(names(&moved), [COUNTER_FILE, RECORD_FILE]);
    assert_eq!(bytes(&moved), operation);
    assert_eq!(counter(&moved), highest);
    assert_eq!(fs::read(&directory).unwrap(), b"not a directory");
    assert_eq!(names(root.path()), ["moved", "volume-1"]);
}

#[test]
fn a_command_that_cannot_be_written_is_refused() {
    let store = Memory::default();
    let input = input();
    let mut record = OperationRecord::new(store.clone());
    store.full.store(true, Atomic::SeqCst);

    let begin = record.begin(&command(41, "mount-1", &input));

    assert_eq!(refusal(&begin.unwrap_err()), "write");
    assert_eq!(store.writes(), 1);
    assert_eq!(*store.bytes(), None);

    // The outcome of a command that did begin cannot be written either. The
    // command then stays without one.
    store.full.store(false, Atomic::SeqCst);
    assert_eq!(
        record.begin(&command(41, "mount-1", &input)).unwrap(),
        Begin::New
    );
    store.full.store(true, Atomic::SeqCst);
    let finish = record.finish("mount-1", ATTACH, &json!("attached"));
    assert_eq!(refusal(&finish.unwrap_err()), "write");
    assert_eq!(
        record.begin(&command(41, "mount-1", &input)).unwrap(),
        Begin::Unfinished
    );
}

#[test]
fn a_write_that_fails_after_the_bytes_are_in_leaves_the_command_unfinished() {
    let store = Memory::default();
    let input = input();
    let mut record = OperationRecord::new(store.clone());
    store.fails_late.store(true, Atomic::SeqCst);

    // The command is refused, so the node does nothing for it.
    let begin = record.begin(&command(41, "mount-1", &input));
    assert_eq!(refusal(&begin.unwrap_err()), "write");

    // It is never taken for new again.
    store.fails_late.store(false, Atomic::SeqCst);
    assert_eq!(
        record.begin(&command(41, "mount-1", &input)).unwrap(),
        Begin::Unfinished
    );
    assert_eq!(store.writes(), 1);
}

#[test]
fn the_counter_is_written_before_the_command_and_only_when_it_goes_up() {
    let store = Memory::default();
    let input = input();
    let uuid = json!({"filesystem_uuid": "0b0e5c8a-7a51-4c0e-9d59-3d1f6a2b4c11"});
    let mut record = OperationRecord::new(store.clone());
    let format = Command {
        step: "make_filesystem",
        ..command(41, "mount-1", &uuid)
    };

    assert_eq!(record.begin(&format).unwrap(), Begin::New);
    assert_eq!(store.order(), [Kept::Counter, Kept::Operation]);
    assert_eq!(store.counter().as_deref(), Some("41\n"));

    // The answer, and the next command of the operation under its counter.
    record
        .finish("mount-1", "make_filesystem", &json!("made"))
        .unwrap();
    let attach = command(41, "mount-1", &input);
    assert_eq!(record.begin(&attach).unwrap(), Begin::New);
    assert_eq!(store.order(), [Kept::Operation, Kept::Operation]);

    // A refused command with a newer counter, then the next operation.
    record.saw(42).unwrap();
    assert_eq!(store.order(), [Kept::Counter]);
    let next = command(43, "mount-2", &input);
    assert_eq!(record.begin(&next).unwrap(), Begin::New);
    assert_eq!(store.order(), [Kept::Counter, Kept::Operation]);
    assert_eq!(store.counter().as_deref(), Some("43\n"));
}

#[test]
fn a_node_that_stops_between_the_counter_and_the_command_keeps_the_operation() {
    let store = Memory::default();
    let input = input();
    let mut record = OperationRecord::new(store.clone());
    record.begin(&command(41, "mount-1", &input)).unwrap();
    record
        .finish("mount-1", ATTACH, &json!("attached"))
        .unwrap();
    let operation = store.bytes().clone();

    // The counter of the next command is written and the command is not.
    store.full.store(true, Atomic::SeqCst);
    let next = command(42, "cleanup-1", &input);
    assert_eq!(refusal(&record.begin(&next).unwrap_err()), "write");
    assert_eq!(store.counter().as_deref(), Some("42\n"));
    assert_eq!(*store.bytes(), operation);
    store.full.store(false, Atomic::SeqCst);

    // The operation from before is still what the record holds. Its own
    // commands are refused, and the next command is new when it comes again.
    let mut restarted = OperationRecord::new(store.clone());
    let recorded = restarted.recorded().unwrap().unwrap();
    assert_eq!(recorded.operation_id, "mount-1");
    let replaced = restarted.begin(&command(41, "mount-1", &input));
    assert_eq!(refusal(&replaced.unwrap_err()), "stale 41 below 42");
    assert_eq!(restarted.begin(&next).unwrap(), Begin::New);
}

#[test]
fn a_counter_that_cannot_be_written_refuses_the_command_and_writes_no_command() {
    let store = Memory::default();
    let input = input();
    let mut record = OperationRecord::new(store.clone());
    store.counter_full.store(true, Atomic::SeqCst);

    let begin = record.begin(&command(41, "mount-1", &input));
    let saw = record.saw(41);

    assert_eq!(refusal(&begin.unwrap_err()), "write");
    assert_eq!(refusal(&saw.unwrap_err()), "write");
    assert_eq!(store.order(), [Kept::Counter, Kept::Counter]);
    assert_eq!(*store.bytes(), None);
    assert_eq!(store.counter(), None);
}

#[test]
fn each_begin_that_is_not_new_writes_nothing() {
    let store = Memory::default();
    let input = input();
    let mut record = OperationRecord::new(store.clone());
    record.begin(&command(41, "mount-1", &input)).unwrap();
    assert_eq!(store.writes(), 1);
    assert_eq!(store.order(), [Kept::Counter, Kept::Operation]);

    assert_eq!(
        record.begin(&command(41, "mount-1", &input)).unwrap(),
        Begin::Unfinished
    );
    record.begin(&command(40, "mount-0", &input)).unwrap_err();
    record.begin(&command(41, "mount-2", &input)).unwrap_err();
    assert_eq!(store.writes(), 1);

    record
        .finish("mount-1", ATTACH, &json!("attached"))
        .unwrap();
    assert_eq!(store.writes(), 2);
    assert_eq!(
        record.begin(&command(41, "mount-1", &input)).unwrap(),
        Begin::Finished(json!("attached"))
    );
    assert_eq!(store.writes(), 2);
    // The one write since the first command is that of the outcome.
    assert_eq!(store.order(), [Kept::Operation]);
}

#[test]
fn an_attach_under_the_id_of_the_written_detach_is_refused_at_every_counter() {
    let attach = input();
    let other = json!({"slot": 0, "path": "/mnt/other"});
    let detach = json!({"attach_operation_id": "mount-1"});
    // The detach: the cleanup under the ID of its attach, or an operation
    // of its own, each without an outcome and with one.
    let rows = [
        ("mount-1", false),
        ("mount-1", true),
        ("unmount-1", false),
        ("unmount-1", true),
    ];
    for (detach_id, finished) in rows {
        let name = format!("{detach_id} finished={finished}");
        let store = Memory::default();
        let mut record = OperationRecord::new(store.clone());
        let attached = command(41, "mount-1", &attach);
        record.begin(&attached).unwrap();
        record
            .finish("mount-1", ATTACH, &json!("attached"))
            .unwrap();
        // The refusal is of the ID of a detach only: under the ID of the
        // written attach, a counter above it is new as before.
        let above = command(42, "mount-1", &attach);
        assert_eq!(record.check(&above).unwrap(), Begin::New, "{name}");
        let taken_out = Command {
            step: "detach",
            ..command(42, detach_id, &detach)
        };
        assert_eq!(record.begin(&taken_out).unwrap(), Begin::New, "{name}");
        if finished {
            record
                .finish(detach_id, "detach", &json!("detached"))
                .unwrap();
        }
        let written = (store.bytes().clone(), store.counter());
        store.order();

        // Above the counter of the detach and at it, with the input of the
        // attach from before and with other input.
        for counter in [43, 42] {
            for input in [&attach, &other] {
                let again = command(counter, detach_id, input);
                let checked = record.check(&again).unwrap_err();
                let begun = record.begin(&again).unwrap_err();
                assert_eq!(refusal(&checked), "reused", "{name} {counter}");
                assert_eq!(refusal(&begun), "reused", "{name} {counter}");
            }
        }
        // Below it the attach is stale, as each command is.
        let below = record.begin(&command(41, detach_id, &attach)).unwrap_err();
        assert_eq!(refusal(&below), "stale 41 below 42", "{name}");
        // No refusal wrote, the counter too: the detach is still the
        // command that the record answers.
        assert_eq!(store.order(), [], "{name}");
        assert_eq!((store.bytes().clone(), store.counter()), written, "{name}");
        let expected = if finished {
            Begin::Finished(json!("detached"))
        } else {
            Begin::Unfinished
        };
        assert_eq!(record.begin(&taken_out).unwrap(), expected, "{name}");
        // An attach under an ID that the record does not hold is new.
        let next = command(43, "mount-2", &attach);
        assert_eq!(record.begin(&next).unwrap(), Begin::New, "{name}");
    }
}

#[test]
fn a_check_answers_as_begin_would_and_writes_nothing() {
    let volume = tempfile::tempdir().unwrap();
    let input = input();
    let first = command(1, "op-1", &input);

    // A new command stays new: the check is no record of it.
    assert_eq!(node(volume.path()).check(&first).unwrap(), Begin::New);
    assert_eq!(names(volume.path()), Vec::<String>::new());
    assert_eq!(node(volume.path()).begin(&first).unwrap(), Begin::New);

    let started = bytes(volume.path());
    assert_eq!(
        node(volume.path()).check(&first).unwrap(),
        Begin::Unfinished
    );
    assert_eq!(bytes(volume.path()), started);

    let outcome = json!("attached");
    node(volume.path())
        .finish("op-1", ATTACH, &outcome)
        .unwrap();
    let finished = bytes(volume.path());
    assert_eq!(
        node(volume.path()).check(&first).unwrap(),
        Begin::Finished(outcome)
    );

    // A refusal of the record is the same from both.
    let second = command(2, "op-2", &input);
    assert_eq!(node(volume.path()).begin(&second).unwrap(), Begin::New);
    let replaced = bytes(volume.path());
    assert_ne!(replaced, finished);
    let checked = node(volume.path()).check(&first).unwrap_err();
    let begun = node(volume.path()).begin(&first).unwrap_err();
    assert_eq!(refusal(&checked), "stale 1 below 2");
    assert_eq!(refusal(&checked), refusal(&begun));
    assert_eq!(bytes(volume.path()), replaced);
}

#[test]
fn a_reader_gets_each_command_of_the_recorded_operation_and_writes_nothing() {
    let volume = tempfile::tempdir().unwrap();
    assert_eq!(node(volume.path()).recorded().unwrap(), None);

    let attach = input();
    let detach = json!({"slot": 1});
    node(volume.path())
        .begin(&command(3, "op-3", &attach))
        .unwrap();
    node(volume.path())
        .finish("op-3", ATTACH, &json!("attached"))
        .unwrap();
    let second = Command {
        step: "detach",
        ..command(3, "op-3", &detach)
    };
    node(volume.path()).begin(&second).unwrap();
    let written = bytes(volume.path());

    let recorded = node(volume.path()).recorded().unwrap().unwrap();

    assert_eq!(recorded.counter, 3);
    assert_eq!(recorded.operation_id, "op-3");
    let finished = RecordedStep {
        input: attach,
        outcome: Some(json!("attached")),
    };
    let started = RecordedStep {
        input: detach,
        outcome: None,
    };
    let steps = BTreeMap::from([
        (ATTACH.to_owned(), finished),
        ("detach".to_owned(), started),
    ]);
    assert_eq!(recorded.steps, steps);
    assert_eq!(bytes(volume.path()), written);

    // Bytes that are not a record are no operation and no empty record.
    fs::write(volume.path().join(RECORD_FILE), b"{").unwrap();
    let unreadable = node(volume.path()).recorded().unwrap_err();
    assert_eq!(refusal(&unreadable), "unreadable");
}

// What a cut write left under each pending name is gone after the next
// write of that file, so a volume never has more than one leftover of each.
#[test]
fn a_write_takes_away_what_a_cut_write_left_under_its_pending_name() {
    let dir = tempfile::tempdir().unwrap();
    let mut file = RecordFile::lock(dir.path()).unwrap();
    fs::write(dir.path().join("operation.json.pending"), b"cut").unwrap();
    fs::write(dir.path().join("command-counter.pending"), b"cut").unwrap();

    file.write(Kept::Operation, b"{}").unwrap();
    file.write(Kept::Counter, b"1").unwrap();

    let names: Vec<String> = fs::read_dir(dir.path())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    assert!(
        names.iter().all(|name| !name.ends_with(".pending")),
        "a leftover of a cut write after the next write: {names:?}"
    );
}

// A write stops at a leftover that it cannot take away, and its error is
// the one of the take-away. With that error passed over, the make of the new
// file fails too, with "already exists": so the kind of the error is what
// shows that the first failure is the answer.
#[test]
fn a_leftover_that_cannot_be_taken_away_is_the_error_of_the_write_and_stays() {
    for kept in [Kept::Operation, Kept::Counter] {
        let dir = tempfile::tempdir().unwrap();
        let mut file = RecordFile::lock(dir.path()).unwrap();
        file.write(kept, b"old").unwrap();
        // Under the pending name is a directory that is not empty: the
        // removal of a file does not take a directory away.
        let leftover = dir.path().join(kept.pending_name());
        fs::create_dir(&leftover).unwrap();
        fs::write(leftover.join("inside"), b"kept").unwrap();

        let written = file.write(kept, b"new");

        assert!(
            matches!(&written, Err(StoreError::Io(error)) if error.kind() == io::ErrorKind::IsADirectory),
            "{kept:?}: {written:?}"
        );
        // Nothing was written: the file has its old bytes, and the
        // directory and what is in it are still there.
        assert_eq!(
            fs::read(dir.path().join(kept.file_name())).unwrap(),
            b"old",
            "{kept:?}"
        );
        assert_eq!(
            names(dir.path()),
            [kept.file_name(), kept.pending_name()],
            "{kept:?}"
        );
        assert_eq!(
            fs::read(leftover.join("inside")).unwrap(),
            b"kept",
            "{kept:?}"
        );
    }
}

// The wait for the lock is on no thread. With one thread for blocking work,
// a wait that stayed on it after its caller went away would keep the next
// piece of such work from starting for as long as the lock is held.
#[test]
fn a_caller_that_goes_away_while_it_waits_keeps_no_thread() {
    let volume = tempfile::tempdir().unwrap();
    let first = RecordFile::lock(volume.path()).unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .max_blocking_threads(1)
        .build()
        .unwrap();

    let (waited, thread_free) = runtime.block_on(async {
        let waiting = RecordFile::lock_async(volume.path());
        let gone = tokio::time::timeout(std::time::Duration::from_millis(200), waiting).await;
        let work = tokio::task::spawn_blocking(|| ());
        let done = tokio::time::timeout(std::time::Duration::from_secs(5), work).await;
        (gone.is_err(), done.is_ok())
    });
    // The lock goes before the checks: a wait that is still on the thread
    // then ends, and the runtime can stop.
    drop(first);
    drop(runtime);

    assert!(waited, "the second opener did not wait");
    assert!(
        thread_free,
        "the wait of the caller that went away keeps the thread"
    );
    // The one that went away holds nothing.
    drop(RecordFile::lock(volume.path()).unwrap());
}

#[test]
fn a_counter_whose_write_failed_late_is_made_durable_before_it_is_answered() {
    let store = Memory::default();
    let mut record = OperationRecord::new(store.clone());
    store.counter_fails_late.store(true, Atomic::SeqCst);
    assert_eq!(refusal(&record.saw(41).unwrap_err()), "write");
    assert_eq!(store.counter().as_deref(), Some("41\n"));
    assert_eq!(store.order(), [Kept::Counter]);
    assert_eq!(store.syncs.load(Atomic::SeqCst), 0);
    store.counter_fails_late.store(false, Atomic::SeqCst);

    // The same counter again is not above what is to be seen. Nothing is
    // written, and the call is not Ok while the value is not durable.
    store.sync_fails.store(true, Atomic::SeqCst);
    assert_eq!(refusal(&record.saw(41).unwrap_err()), "write");
    store.sync_fails.store(false, Atomic::SeqCst);
    record.saw(41).unwrap();
    assert_eq!(store.order(), []);
    assert_eq!(store.syncs.load(Atomic::SeqCst), 2);
    assert_eq!(store.counter().as_deref(), Some("41\n"));

    // So for a counter below it, and so before a command under it begins.
    record.saw(40).unwrap();
    assert_eq!(store.syncs.load(Atomic::SeqCst), 3);
    let input = input();
    store.sync_fails.store(true, Atomic::SeqCst);
    let begin = record.begin(&command(41, "mount-1", &input));
    assert_eq!(refusal(&begin.unwrap_err()), "write");
    assert_eq!(*store.bytes(), None);
    assert_eq!(store.order(), []);
}

#[test]
fn a_mark_that_failed_late_is_made_durable_before_it_is_answered() {
    let store = Memory::default();
    let mut record = OperationRecord::new(store.clone());
    store.mark_fails_late.store(true, Atomic::SeqCst);
    assert_eq!(refusal(&record.mark_attached_once().unwrap_err()), "write");
    assert!(record.attached_once().unwrap());
    assert_eq!(store.syncs.load(Atomic::SeqCst), 0);
    store.mark_fails_late.store(false, Atomic::SeqCst);

    // The fact is to be seen, so it is not written again, and the call is
    // not Ok while the fact is not durable.
    store.sync_fails.store(true, Atomic::SeqCst);
    assert_eq!(refusal(&record.mark_attached_once().unwrap_err()), "write");
    store.sync_fails.store(false, Atomic::SeqCst);
    record.mark_attached_once().unwrap();
    assert_eq!(store.marks.load(Atomic::SeqCst), 1);
    assert_eq!(store.syncs.load(Atomic::SeqCst), 2);
    assert_eq!(store.order(), []);
}

#[test]
fn an_outcome_whose_write_failed_late_is_made_durable_before_it_is_answered() {
    let store = Memory::default();
    let mut record = OperationRecord::new(store.clone());
    let input = input();
    let first = command(41, "mount-1", &input);
    assert_eq!(record.begin(&first).unwrap(), Begin::New);
    // A command with no outcome has nothing to make durable.
    assert_eq!(record.check(&first).unwrap(), Begin::Unfinished);
    assert_eq!(store.syncs.load(Atomic::SeqCst), 0);
    let outcome = json!({"attached": true});
    store.fails_late.store(true, Atomic::SeqCst);
    let finish = record.finish("mount-1", ATTACH, &outcome);
    assert_eq!(refusal(&finish.unwrap_err()), "write");
    store.fails_late.store(false, Atomic::SeqCst);
    let written = store.bytes().clone();
    assert_eq!(
        store.order(),
        [Kept::Counter, Kept::Operation, Kept::Operation]
    );

    // The outcome is to be seen. The command again does not get it while
    // it is not durable, from `check` or from `begin`.
    store.sync_fails.store(true, Atomic::SeqCst);
    assert_eq!(refusal(&record.check(&first).unwrap_err()), "write");
    assert_eq!(refusal(&record.begin(&first).unwrap_err()), "write");
    store.sync_fails.store(false, Atomic::SeqCst);
    assert_eq!(
        record.check(&first).unwrap(),
        Begin::Finished(outcome.clone())
    );
    assert_eq!(record.begin(&first).unwrap(), Begin::Finished(outcome));
    assert_eq!(store.syncs.load(Atomic::SeqCst), 4);
    // Nothing was written for it.
    assert_eq!(store.order(), []);
    assert_eq!(*store.bytes(), written);
}

#[test]
fn a_sync_of_the_files_writes_nothing_and_needs_the_directory() {
    use std::os::unix::fs::MetadataExt as _;

    let root = tempfile::tempdir().unwrap();
    let directory = root.path().join("volume-1");
    fs::create_dir(&directory).unwrap();
    let mut record = node(&directory);
    record.saw(41).unwrap();
    record.mark_attached_once().unwrap();
    let written = fs::metadata(directory.join(COUNTER_FILE)).unwrap().ino();

    // Each of the two calls again only syncs.
    record.saw(41).unwrap();
    record.mark_attached_once().unwrap();
    assert_eq!(names(&directory), [ATTACHED_ONCE_FILE, COUNTER_FILE]);
    assert_eq!(counter(&directory), "41\n");
    // The counter's file is the one from before, not a new one in its place.
    let after = fs::metadata(directory.join(COUNTER_FILE)).unwrap().ino();
    assert_eq!(after, written);

    // A directory that is gone has nothing to make durable.
    drop(record);
    let file = RecordFile::lock(&directory).unwrap();
    fs::remove_file(directory.join(COUNTER_FILE)).unwrap();
    fs::remove_file(directory.join(ATTACHED_ONCE_FILE)).unwrap();
    fs::remove_dir(&directory).unwrap();
    assert!(matches!(file.sync(), Err(StoreError::NoVolume)));
    assert!(names(root.path()).is_empty());
}

// A store that knows what a reader sees and what a crash leaves. A write
// that fails late leaves its bytes to be seen and not durable, as a rename
// whose directory did not sync. A sync, and each write that returns Ok,
// makes all that is seen durable, as a sync of the directory does.
#[derive(Clone, Default)]
struct CrashDisk {
    seen: Arc<Mutex<Files>>,
    durable: Arc<Mutex<Files>>,
    fails_late: Arc<Mutex<Option<Kept>>>,
}

// The operation and the counter.
type Files = [Option<Vec<u8>>; 2];

impl CrashDisk {
    const fn index(kept: Kept) -> usize {
        match kept {
            Kept::Operation => 0,
            Kept::Counter => 1,
        }
    }

    fn seen(&self) -> MutexGuard<'_, Files> {
        self.seen.lock().unwrap()
    }

    fn fail_late(&self, kept: Option<Kept>) {
        *self.fails_late.lock().unwrap() = kept;
    }

    fn fails_late(&self, kept: Kept) -> bool {
        *self.fails_late.lock().unwrap() == Some(kept)
    }

    fn make_durable(&self) {
        let seen = self.seen().clone();
        *self.durable.lock().unwrap() = seen;
    }

    fn crash(&self) {
        let durable = self.durable.lock().unwrap().clone();
        *self.seen() = durable;
    }
}

impl RecordStore for CrashDisk {
    fn read(&self, kept: Kept) -> Result<Option<Vec<u8>>, StoreError> {
        Ok(self.seen()[Self::index(kept)].clone())
    }

    fn write(&mut self, kept: Kept, bytes: &[u8]) -> Result<(), StoreError> {
        self.seen()[Self::index(kept)] = Some(bytes.to_vec());
        if self.fails_late(kept) {
            return Err(io::Error::other("the directory did not sync").into());
        }
        self.sync()
    }

    fn attached_once(&self) -> Result<bool, StoreError> {
        Ok(false)
    }

    fn mark_attached_once(&mut self) -> Result<(), StoreError> {
        Ok(())
    }

    fn sync(&self) -> Result<(), StoreError> {
        self.make_durable();
        Ok(())
    }
}

#[test]
fn a_stale_refusal_from_a_counter_that_was_not_synced_stays_after_a_crash() {
    let disk = CrashDisk::default();
    let mut record = OperationRecord::new(disk.clone());
    record.saw(39).unwrap();
    disk.fail_late(Some(Kept::Counter));
    record.saw(41).unwrap_err();
    disk.fail_late(None);
    let input = input();
    let forty = command(40, "op-40", &input);
    let before = record.check(&forty).map_err(|error| refusal(&error));
    drop(record);
    disk.crash();

    let after = OperationRecord::new(disk.clone())
        .check(&forty)
        .map_err(|error| refusal(&error));

    assert_eq!(before, Err("stale 40 below 41".to_owned()));
    assert_eq!(
        after, before,
        "command 40 was refused as stale before the crash and is not after it"
    );
}

#[test]
fn a_reused_refusal_from_an_operation_that_was_not_synced_stays_after_a_crash() {
    let disk = CrashDisk::default();
    let mut record = OperationRecord::new(disk.clone());
    let input = input();
    // The counter of op-41 is durable, and its command is only to be seen.
    disk.fail_late(Some(Kept::Operation));
    record.begin(&command(41, "op-41", &input)).unwrap_err();
    disk.fail_late(None);
    let other = command(41, "op-other", &input);
    let before = record.begin(&other).map_err(|error| refusal(&error));
    drop(record);
    disk.crash();

    let after = OperationRecord::new(disk.clone())
        .begin(&other)
        .map_err(|error| refusal(&error));

    assert_eq!(before, Err("reused".to_owned()));
    assert_eq!(
        after, before,
        "op-other was refused at counter 41 before the crash and is not after it"
    );
}

#[test]
fn a_refusal_whose_sync_fails_is_a_write_error_and_not_the_refusal() {
    let store = Memory::default();
    let mut record = OperationRecord::new(store.clone());
    let input = input();
    let first = command(41, "mount-1", &input);
    assert_eq!(record.begin(&first).unwrap(), Begin::New);
    assert_eq!(store.order(), [Kept::Counter, Kept::Operation]);
    let stale = command(40, "mount-0", &input);
    let reused = command(41, "mount-2", &input);

    store.sync_fails.store(true, Atomic::SeqCst);
    for refused in [&stale, &reused] {
        assert_eq!(refusal(&record.check(refused).unwrap_err()), "write");
        assert_eq!(refusal(&record.begin(refused).unwrap_err()), "write");
    }
    store.sync_fails.store(false, Atomic::SeqCst);
    assert_eq!(
        refusal(&record.begin(&stale).unwrap_err()),
        "stale 40 below 41"
    );
    assert_eq!(refusal(&record.check(&reused).unwrap_err()), "reused");

    // Each of the six answers asked for one sync, and none wrote.
    assert_eq!(store.syncs.load(Atomic::SeqCst), 6);
    assert_eq!(store.order(), []);
    assert_eq!(record.check(&first).unwrap(), Begin::Unfinished);
}

#[test]
fn each_sync_that_the_files_promise_is_done() {
    let volume = tempfile::tempdir().unwrap();
    let mut file = RecordFile::lock(volume.path()).unwrap();
    // What a sync was of: a file, or the directory that holds its name.
    let (file_synced, name_synced) = (false, true);
    let syncs = || SYNCS.take();
    syncs();

    // A sync by itself is one of the directory.
    file.sync().unwrap();
    assert_eq!(syncs(), [name_synced]);
    // A write syncs the new file and then its name.
    file.write(Kept::Counter, b"41\n").unwrap();
    assert_eq!(syncs(), [file_synced, name_synced]);
    // So does the mark. When it is there, only the name is synced.
    file.mark_attached_once().unwrap();
    assert_eq!(syncs(), [file_synced, name_synced]);
    file.mark_attached_once().unwrap();
    assert_eq!(syncs(), [name_synced]);
}
