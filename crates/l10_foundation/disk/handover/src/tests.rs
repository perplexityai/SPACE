use std::collections::BTreeSet;
use std::os::unix::fs::symlink;
use std::time::SystemTime;

use super::*;

fn note() -> Note {
    Note {
        volume_id: Uuid::from_u128(1),
        merged_layer_id: Uuid::from_u128(2),
        attachment_id: Uuid::from_u128(3),
        fencing_token: 4,
        run_layer_ids: vec![Uuid::from_u128(5), Uuid::from_u128(6)],
        content: Some(Content {
            size_bytes: 3,
            sha256: "a".repeat(64),
        }),
        adopt: false,
        clear: None,
    }
}

#[test]
fn a_note_and_its_answer_are_read_back_and_removed() {
    let dir = tempfile::tempdir().unwrap();
    let folder = Folder::new(dir.path());
    let note = note();
    let merged = note.merged_layer_id;
    assert_eq!(folder.note(merged).unwrap(), None);
    folder.write_note(&note).unwrap();
    folder.write_answer(&Answer::none(&note)).unwrap();
    fs::write(folder.file(merged), b"abc").unwrap();
    assert_eq!(folder.note(merged).unwrap(), Some(note.clone()));
    assert_eq!(folder.answer(merged).unwrap(), Some(Answer::none(&note)));
    // The answer and the link are no notes, and no write is left behind.
    assert_eq!(folder.layers().unwrap(), BTreeSet::from([merged]));
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 3);
    folder.remove(merged).unwrap();
    folder.remove(merged).unwrap();
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
}

#[test]
fn what_the_other_side_put_there_is_not_trusted() {
    let dir = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    let folder = Folder::new(dir.path());
    let note = note();
    let merged = note.merged_layer_id;
    let path = dir.path().join(format!("{merged}.merge"));

    let elsewhere = outside.path().join("note");
    fs::write(&elsewhere, serde_json::to_vec(&note).unwrap()).unwrap();
    symlink(&elsewhere, &path).unwrap();
    assert!(matches!(folder.note(merged), Err(ReadError::Io(_))));
    // A write replaces the link and leaves its target alone.
    let mut changed = note.clone();
    changed.adopt = true;
    folder.write_note(&changed).unwrap();
    assert_eq!(folder.note(merged).unwrap(), Some(changed));
    assert_eq!(
        fs::read(&elsewhere).unwrap(),
        serde_json::to_vec(&note).unwrap()
    );

    fs::write(&path, vec![b' '; MOST_BYTES as usize + 1]).unwrap();
    assert!(matches!(folder.note(merged), Err(ReadError::Size { .. })));
    fs::write(&path, b"{").unwrap();
    assert!(matches!(folder.note(merged), Err(ReadError::Malformed(_))));
    let mut other = note.clone();
    other.merged_layer_id = Uuid::from_u128(9);
    fs::write(&path, serde_json::to_vec(&other).unwrap()).unwrap();
    assert!(matches!(folder.note(merged), Err(ReadError::OtherLayer(_))));
    fs::remove_file(&path).unwrap();
    fs::create_dir(&path).unwrap();
    assert!(matches!(folder.note(merged), Err(ReadError::NotAFile)));

    let file = folder.file(merged);
    symlink(&elsewhere, &file).unwrap();
    assert!(matches!(folder.open_file(merged, 3), Err(ReadError::Io(_))));
    fs::remove_file(&file).unwrap();
    fs::write(&file, b"abcd").unwrap();
    assert!(matches!(
        folder.open_file(merged, 3),
        Err(ReadError::Size { found: 4, .. })
    ));
}

/// The other side may remove a file that looks left behind.
#[test]
fn a_write_whose_unfinished_file_was_removed_fails_and_can_be_made_again() {
    let dir = tempfile::tempdir().unwrap();
    let folder = Folder::new(dir.path());
    let note = note();
    let merged = note.merged_layer_id;
    folder.write_note(&note).unwrap();
    let mut changed = note.clone();
    changed.adopt = true;
    let path = dir.path().join(format!("{merged}.merge"));

    let removed = folder.write_then(&path, &changed, |unfinished| {
        fs::remove_file(unfinished).unwrap();
    });

    assert_eq!(removed.unwrap_err().kind(), io::ErrorKind::NotFound);
    assert_eq!(folder.note(merged).unwrap(), Some(note));
    folder.write_note(&changed).unwrap();
    assert_eq!(folder.note(merged).unwrap(), Some(changed));
}

#[test]
fn a_file_that_the_other_side_removed_first_does_not_end_the_listing() {
    let dir = tempfile::tempdir().unwrap();
    let folder = Folder::new(dir.path());
    let old = std::time::SystemTime::now() - Duration::from_secs(3600);
    for round in 0..20 {
        for number in 0..100 {
            let name = format!("{}.merge.{round}-{number}.tmp", Uuid::from_u128(2));
            let file = File::create(dir.path().join(name)).unwrap();
            file.set_modified(old).unwrap();
        }
        // Both list the same files, and each removes what the other has not.
        let start = std::sync::Barrier::new(2);
        std::thread::scope(|sides| {
            let list = || {
                start.wait();
                folder.layers().unwrap();
            };
            sides.spawn(list);
            sides.spawn(list);
        });
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
    }
}

#[test]
fn a_temporary_file_removed_before_its_lock_is_made_again() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("unfinished");
    let mut first = true;
    let file = create_locked(&path, |path| {
        if std::mem::take(&mut first) {
            fs::remove_file(path).unwrap();
        }
    })
    .unwrap();
    assert_eq!(file.metadata().unwrap().nlink(), 1);
    assert!(path.exists());
}

#[test]
fn a_link_that_takes_an_old_file_s_place_is_skipped() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("unfinished");
    let old = File::create(&path).unwrap();
    old.set_modified(SystemTime::UNIX_EPOCH).unwrap();
    let entry = fs::read_dir(dir.path()).unwrap().next().unwrap().unwrap();
    remove_if_old_then(&entry, |path| {
        fs::remove_file(path).unwrap();
        symlink("elsewhere", path).unwrap();
    })
    .unwrap();
    assert!(fs::symlink_metadata(&path).unwrap().is_symlink());
}

#[test]
fn a_scan_whose_file_another_scan_removed_leaves_the_new_one() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("unfinished");
    let old = File::create(&path).unwrap();
    old.set_modified(SystemTime::UNIX_EPOCH).unwrap();
    let held = File::open(&path).unwrap();
    let entry = fs::read_dir(dir.path()).unwrap().next().unwrap().unwrap();
    remove_if_old(&entry).unwrap();
    let new = create_locked(&path, |_| {}).unwrap();
    remove_unlocked(&path, Some(held)).unwrap();
    assert_eq!(new.metadata().unwrap().nlink(), 1);
}

fn at(seconds: u64) -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_secs(seconds)
}

fn holds_path(folder: &Folder, merged: Uuid) -> PathBuf {
    folder.path().join(format!("{merged}.merge-holds"))
}

fn since(folder: &Folder, merged: Uuid) -> Option<u64> {
    read::<Holds>(&holds_path(folder, merged))
        .unwrap()
        .map(|holds| holds.since.as_secs())
}

/// Notes that differ from `note()` in one part of which adopt it is.
fn other_adopts() -> [Note; 3] {
    let mut attachment = note();
    attachment.attachment_id = Uuid::from_u128(7);
    let mut token = note();
    token.fencing_token += 1;
    let mut run = note();
    run.run_layer_ids.reverse();
    [attachment, token, run]
}

#[test]
fn the_time_of_the_first_ask_is_kept_when_the_same_adopt_is_asked_again() {
    let dir = tempfile::tempdir().unwrap();
    let folder = Folder::new(dir.path());
    let mut note = note();
    let merged = note.merged_layer_id;
    folder.keep_holds(&note, at(1_000)).unwrap();
    assert_eq!(since(&folder, merged), Some(1_000));
    // None of these says which adopt it is.
    note.content = None;
    note.adopt = true;
    note.clear = Some(String::new());
    folder.keep_holds(&note, at(5_000)).unwrap();
    assert_eq!(since(&folder, merged), Some(1_000));
}

#[test]
fn another_adopt_of_the_layer_is_timed_from_its_own_first_ask() {
    for other in other_adopts() {
        let dir = tempfile::tempdir().unwrap();
        let folder = Folder::new(dir.path());
        let merged = other.merged_layer_id;
        folder.keep_holds(&note(), at(1_000)).unwrap();
        folder.keep_holds(&other, at(5_000)).unwrap();
        assert_eq!(since(&folder, merged), Some(5_000), "{other:?}");
        let too_long = at(5_000) + HELD_AFTER;
        assert!(folder.held_too_long(&other, too_long).unwrap(), "{other:?}");
    }
}

#[test]
fn a_hold_is_too_long_from_held_after_the_first_ask_on() {
    let dir = tempfile::tempdir().unwrap();
    let folder = Folder::new(dir.path());
    let note = note();
    let merged = note.merged_layer_id;
    let first = at(1_000_000);
    let second = Duration::from_secs(1);
    // With no ask kept, no time is long, and nothing is made.
    assert!(!folder.held_too_long(&note, first + HELD_AFTER).unwrap());
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
    folder.keep_holds(&note, first).unwrap();
    let held = |now| folder.held_too_long(&note, now).unwrap();
    assert!(!held(first - second));
    assert!(!held(first));
    assert!(!held(first + HELD_AFTER - second));
    assert!(held(first + HELD_AFTER));
    assert!(held(first + HELD_AFTER + second));
    // Looking does not take the ask away.
    assert_eq!(since(&folder, merged), Some(1_000_000));

    // A first ask late in a second is not counted from the start of it.
    let first = at(1_000) + Duration::from_millis(999);
    folder.remove_holds(merged).unwrap();
    folder.keep_holds(&note, first).unwrap();
    assert!(!held(at(1_000) + HELD_AFTER));
    assert!(!held(first + HELD_AFTER - Duration::from_nanos(1)));
    assert!(held(first + HELD_AFTER));
}

#[test]
fn holds_of_anything_else_or_that_do_not_read_are_removed() {
    let outside = tempfile::tempdir().unwrap();
    let elsewhere = outside.path().join("holds");
    let note = note();
    let merged = note.merged_layer_id;
    let late = at(1_000) + HELD_AFTER;
    let removed = |put: &dyn Fn(&Folder, &Path), what: &str| {
        let dir = tempfile::tempdir().unwrap();
        let folder = Folder::new(dir.path());
        let path = holds_path(&folder, merged);
        put(&folder, &path);
        assert!(!folder.held_too_long(&note, late).unwrap(), "{what}");
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0, "{what}");
    };

    for other in other_adopts() {
        removed(
            &|folder, _| folder.keep_holds(&other, at(1_000)).unwrap(),
            &format!("{other:?}"),
        );
    }
    // Under the name of this layer, about another.
    removed(
        &|folder, path| {
            folder.keep_holds(&note, at(1_000)).unwrap();
            let mut holds: Holds = read(path).unwrap().unwrap();
            holds.merged_layer_id = Uuid::from_u128(9);
            fs::write(path, serde_json::to_vec(&holds).unwrap()).unwrap();
        },
        "another layer",
    );
    removed(&|_, path| fs::write(path, b"{").unwrap(), "malformed");
    removed(
        &|_, path| fs::write(path, vec![b' '; MOST_BYTES as usize + 1]).unwrap(),
        "too large",
    );
    removed(
        &|folder, path| {
            // Good holds, but behind a link.
            folder.keep_holds(&note, at(1_000)).unwrap();
            fs::rename(path, &elsewhere).unwrap();
            symlink(&elsewhere, path).unwrap();
        },
        "a link",
    );
    // The link went, not what it pointed at.
    assert!(elsewhere.exists());
}

#[test]
fn holds_are_removed_alone_or_with_the_rest_of_their_layer() {
    let dir = tempfile::tempdir().unwrap();
    let folder = Folder::new(dir.path());
    let note = note();
    let merged = note.merged_layer_id;
    folder.write_note(&note).unwrap();
    folder.keep_holds(&note, at(1_000)).unwrap();
    folder.remove_holds(merged).unwrap();
    folder.remove_holds(merged).unwrap();
    assert_eq!(since(&folder, merged), None);
    assert_eq!(folder.note(merged).unwrap(), Some(note.clone()));

    folder.keep_holds(&note, at(1_000)).unwrap();
    folder.remove(merged).unwrap();
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
}

#[test]
fn a_layer_that_has_only_holds_is_listed() {
    let dir = tempfile::tempdir().unwrap();
    let folder = Folder::new(dir.path());
    let note = note();
    folder.keep_holds(&note, at(1_000)).unwrap();
    assert_eq!(
        folder.layers().unwrap(),
        BTreeSet::from([note.merged_layer_id])
    );
}
