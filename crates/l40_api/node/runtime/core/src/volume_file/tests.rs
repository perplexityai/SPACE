use std::fs;
use std::io::Read as _;
use std::os::unix::fs::{PermissionsExt as _, symlink};
use std::path::PathBuf;
use std::process::Command;
use std::sync::mpsc;
use std::time::Duration;

use pplx_space_byte_size::DiskSize;

use super::note::{self, PENDING_FILE, SYNCS};
use super::*;

const VOLUME: &str = "volume-a";

fn take(root: &Path) -> VolumeFileHold {
    VolumeFileHold::take(root, VOLUME).unwrap()
}

fn note_path(hold: &VolumeFileHold) -> PathBuf {
    hold.lock.kept_path().join(NOTE_FILE)
}

fn written(hold: &VolumeFileHold) -> (u64, String, Option<Ending>) {
    let note = hold.note().unwrap().unwrap();
    (note.counter, note.operation_id, note.begun)
}

#[test]
fn a_note_is_read_under_the_lock_it_was_written_under() {
    let root = tempfile::tempdir().unwrap();
    let mut first = take(root.path());
    assert!(first.note().unwrap().is_none());
    let (sender, receiver) = mpsc::channel();
    std::thread::scope(|scope| {
        scope.spawn(|| sender.send(take(root.path()).note().unwrap()).unwrap());
        // The second hold waits, so what it reads is what the first wrote.
        receiver
            .recv_timeout(Duration::from_millis(500))
            .unwrap_err();
        first.write(2, "make", None).unwrap();
        drop(first);
        let note = receiver.recv_timeout(Duration::from_secs(30)).unwrap();
        assert_eq!(note, Some(Note::new(2, "make", None)));
    });
}

#[test]
fn a_note_that_was_cut_short_is_refused_and_not_read_as_none() {
    let root = tempfile::tempdir().unwrap();
    let mut hold = take(root.path());
    hold.write(3, "delete", Some(Ending::Delete)).unwrap();
    let path = note_path(&hold);
    let whole = fs::read(&path).unwrap();
    // All but the closing brace and the newline, half, and nothing.
    for length in [whole.len() - 2, whole.len() / 2, 0] {
        fs::write(&path, &whole[..length]).unwrap();
        let error = hold.note().unwrap_err().to_string();
        assert!(error.contains("cut short"), "{length}: {error}");
        assert!(matches!(
            hold.write(9, "later", None),
            Err(RecordError::Unreadable(_))
        ));
        assert_eq!(fs::read(&path).unwrap(), whole[..length]);
    }
    drop(hold);
    assert!(matches!(
        VolumeFileHold::take(root.path(), VOLUME),
        Err(HoldError::Note(RecordError::Unreadable(_)))
    ));
}

#[test]
fn a_note_outlives_a_discard_and_a_retire_of_the_drive() {
    let root = tempfile::tempdir().unwrap();
    let size = DiskSize::b(4096).unwrap();
    let drive = || FileDrive::new(root.path(), VOLUME, false).unwrap();
    let mut hold = take(root.path());
    drive().create(&mut hold.lock, size).unwrap();
    hold.write(4, "discard", Some(Ending::Discard)).unwrap();

    drive().discard(&mut hold.lock, &[]).unwrap();
    assert!(!root.path().join(VOLUME).exists());
    drop(hold);
    let mut hold = take(root.path());
    assert_eq!(
        written(&hold),
        (4, "discard".to_owned(), Some(Ending::Discard))
    );

    drive().create(&mut hold.lock, size).unwrap();
    hold.write(5, "delete", Some(Ending::Delete)).unwrap();
    drive().retire(&mut hold.lock, &[]).unwrap();
    assert!(!root.path().join(VOLUME).exists());
    drop(hold);
    let hold = take(root.path());
    assert_eq!(
        written(&hold),
        (5, "delete".to_owned(), Some(Ending::Delete))
    );
}

#[test]
fn a_note_never_goes_back_to_a_lower_counter() {
    let root = tempfile::tempdir().unwrap();
    let mut hold = take(root.path());
    hold.write(5, "make", None).unwrap();
    assert!(matches!(
        hold.write(4, "delete", Some(Ending::Delete)),
        Err(RecordError::Stale {
            counter: 4,
            recorded: 5
        })
    ));
    drop(hold);
    let mut hold = take(root.path());
    assert_eq!(written(&hold), (5, "make".to_owned(), None));
    hold.write(6, "discard", Some(Ending::Discard)).unwrap();
    assert_eq!(
        written(&hold),
        (6, "discard".to_owned(), Some(Ending::Discard))
    );
}

#[test]
fn the_same_counter_with_another_operation_is_refused() {
    let root = tempfile::tempdir().unwrap();
    let mut hold = take(root.path());
    hold.write(7, "discard", Some(Ending::Discard)).unwrap();
    assert!(matches!(
        hold.write(7, "another", None),
        Err(RecordError::Reused)
    ));
    assert_eq!(
        written(&hold),
        (7, "discard".to_owned(), Some(Ending::Discard))
    );
    // The same operation again joins it, and may end it.
    hold.check(7, "discard").unwrap();
    hold.write(7, "discard", None).unwrap();
    assert_eq!(written(&hold), (7, "discard".to_owned(), None));
}

#[test]
fn a_note_of_another_unreadable_form_is_refused() {
    let root = tempfile::tempdir().unwrap();
    let mut hold = take(root.path());
    let path = note_path(&hold);
    let refused = |hold: &VolumeFileHold, why: &str| {
        let error = hold.note().unwrap_err().to_string();
        assert!(error.contains(why), "{why}: {error}");
        assert!(matches!(
            hold.check(9, "later"),
            Err(RecordError::Unreadable(_))
        ));
    };
    let valid = r#"{"version":1,"counter":1,"operation_id":"a","begun":null}"#;
    for (text, why) in [
        (valid.replace(":1,\"c", ":2,\"c"), "unknown version"),
        (valid.replace('}', ",\"other\":0}"), "known form"),
        (valid.replace(",\"begun\":null", ""), "known form"),
        (valid.replace("null", "\"rename\""), "known form"),
        (format!("{valid}{}", " ".repeat(4096)), "too long"),
    ] {
        fs::write(&path, text).unwrap();
        refused(&hold, why);
    }

    // The same bytes are read when they are a file of their own.
    fs::write(&path, valid).unwrap();
    assert_eq!(hold.note().unwrap(), Some(Note::new(1, "a", None)));
    let elsewhere = root.path().join("elsewhere");
    fs::rename(&path, &elsewhere).unwrap();
    symlink(&elsewhere, &path).unwrap();
    refused(&hold, "symbolic link");
    fs::remove_file(&elsewhere).unwrap();
    refused(&hold, "symbolic link");
    fs::remove_file(&path).unwrap();

    fs::create_dir(&path).unwrap();
    refused(&hold, "not a regular file");
    fs::remove_dir(&path).unwrap();

    fs::write(&path, valid).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o000)).unwrap();
    // Root reads a file of any mode.
    if fs::File::open(&path).is_err() {
        refused(&hold, "denied");
    } else {
        eprintln!("skipped: this run reads a file of mode 000, so no refusal to check");
    }
    fs::remove_file(&path).unwrap();

    // What could not be read back is not written.
    assert!(matches!(
        hold.write(1, &"a".repeat(4096), None),
        Err(RecordError::Write(_))
    ));
    assert!(hold.note().unwrap().is_none());

    // With the kept directory gone there is no telling that there was none.
    fs::rename(hold.lock.kept_path(), root.path().join("aside")).unwrap();
    refused(&hold, "No such file");
    // Nor in a directory that was put where the locked one was.
    fs::create_dir(hold.lock.kept_path()).unwrap();
    refused(&hold, "not at its path");
}

#[test]
fn a_leftover_of_a_cut_write_stops_neither_a_read_nor_a_write() {
    let root = tempfile::tempdir().unwrap();
    let mut hold = take(root.path());
    let pending = hold.lock.kept_path().join(PENDING_FILE);
    fs::write(&pending, "{\"vers").unwrap();
    assert!(hold.note().unwrap().is_none());
    hold.write(1, "make", None).unwrap();

    // A link under the name is removed, and nothing is written through it.
    let target = root.path().join("target");
    fs::write(&target, "kept").unwrap();
    symlink(&target, &pending).unwrap();
    hold.write(2, "delete", Some(Ending::Delete)).unwrap();
    assert_eq!(fs::read_to_string(&target).unwrap(), "kept");
    assert_eq!(
        written(&hold),
        (2, "delete".to_owned(), Some(Ending::Delete))
    );
}

#[test]
fn a_write_into_a_swapped_kept_directory_is_not_ok() {
    let root = tempfile::tempdir().unwrap();
    let hold = take(root.path());
    let kept = hold.lock.kept_path();
    let aside = root.path().join("aside");
    // What an earlier write left in the locked directory, and a file of the same name in the other.
    fs::write(kept.join(PENDING_FILE), "left").unwrap();
    fs::rename(kept, &aside).unwrap();
    fs::create_dir(kept).unwrap();
    fs::write(kept.join(PENDING_FILE), "other").unwrap();
    // `write` checks the directory before it calls this, so the swap is between that check and the
    // replace.
    let error = note::write(kept, hold.lock.kept(), &Note::new(1, "make", None)).unwrap_err();
    assert!(
        matches!(&error, RecordError::Unreadable(why) if why.contains("not at its path")),
        "{error:?}"
    );
    assert!(aside.join(NOTE_FILE).exists());
    assert!(!kept.join(NOTE_FILE).exists());
    assert_eq!(
        fs::read_to_string(kept.join(PENDING_FILE)).unwrap(),
        "other"
    );
}

#[test]
fn the_note_is_opened_in_the_locked_directory_and_not_at_its_path() {
    let root = tempfile::tempdir().unwrap();
    let mut hold = take(root.path());
    hold.write(1, "make", None).unwrap();
    let kept = hold.lock.kept_path();
    fs::rename(kept, root.path().join("aside")).unwrap();
    fs::create_dir(kept).unwrap();
    fs::write(kept.join(NOTE_FILE), "other").unwrap();
    // `read` checks the directory before it calls this, so the swap is between that check and the
    // open.
    let mut text = String::new();
    let mut file = note::open(kept, hold.lock.kept()).unwrap().unwrap();
    file.read_to_string(&mut text).unwrap();
    assert!(text.contains("\"make\""), "{text}");
}

#[test]
fn no_note_in_a_directory_that_left_its_path_is_an_error() {
    let root = tempfile::tempdir().unwrap();
    let hold = take(root.path());
    let kept = hold.lock.kept_path();
    fs::rename(kept, root.path().join("aside")).unwrap();
    fs::create_dir(kept).unwrap();
    // As above: the swap is between the check of `read` and the open.
    let error = note::open(kept, hold.lock.kept()).unwrap_err();
    assert!(
        matches!(&error, RecordError::Unreadable(why) if why.contains("not at its path")),
        "{error:?}"
    );
}

#[test]
fn a_pipe_at_the_name_of_the_note_is_refused() {
    let root = tempfile::tempdir().unwrap();
    let hold = take(root.path());
    let made = Command::new("mkfifo")
        .arg(note_path(&hold))
        .status()
        .unwrap();
    assert!(made.success());
    let (sender, receiver) = mpsc::channel();
    // Not joined: a read that waits for a writer must fail the test and not hang it.
    std::thread::spawn(move || sender.send(hold.note().map_err(|error| error.to_string())));
    let error = receiver
        .recv_timeout(Duration::from_secs(10))
        .expect("the read waits for a writer")
        .unwrap_err();
    assert!(error.contains("not a regular file"), "{error}");
}

#[test]
fn a_directory_at_the_pending_name_gives_the_error_of_the_remove() {
    let root = tempfile::tempdir().unwrap();
    let mut hold = take(root.path());
    fs::create_dir(hold.lock.kept_path().join(PENDING_FILE)).unwrap();
    // The kind that this platform gives for a remove of a directory as a file.
    let scratch = tempfile::tempdir().unwrap();
    let expected = fs::remove_file(scratch.path()).unwrap_err().kind();
    let error = hold.write(1, "make", None).unwrap_err();
    assert!(
        matches!(&error, RecordError::Write(cause) if cause.kind() == expected),
        "{error:?}"
    );
}

#[test]
fn a_write_syncs_the_file_and_then_the_kept_directory() {
    let root = tempfile::tempdir().unwrap();
    let mut hold = take(root.path());
    SYNCS.take();
    hold.write(1, "make", None).unwrap();
    assert_eq!(SYNCS.take(), [false, true]);
}
