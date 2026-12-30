use super::*;

fn word(folder: &Path) -> Arc<RunMark> {
    let (word, opened) = (folder.join("v.run-mark"), folder.join("v.opened"));
    Arc::new(RunMark::create(&word, 1, "boot", &opened).unwrap())
}

/// A save is refused by what the next server reads here.
#[test]
fn a_new_server_keeps_what_the_earlier_one_noted() {
    let temp = tempfile::tempdir().unwrap();
    let (path, word) = (temp.path().join("v.refused-mark"), word(temp.path()));
    let first = RefusedMark::open(&path, "boot", false, Arc::clone(&word));
    assert_eq!(first.refused_for_room(), Some(false));
    assert!(first.note_room());
    drop(first);
    let next = RefusedMark::open(&path, "boot", true, Arc::clone(&word));
    assert_eq!(next.refused_for_room(), Some(true));
    assert_eq!(next.serve_failed(), Some(false));
    assert!(next.note_serve());
    assert_eq!(
        fs::read(&path).unwrap(),
        encode(true, true, "boot").unwrap()
    );
    assert!(!word.has_failed());
}

#[test]
fn a_mark_that_cannot_be_trusted_is_not_known_and_a_note_fails_the_word() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("v.refused-mark");
    let torn = b"rone ".to_vec();
    let other_boot = encode(false, false, "other").unwrap();
    for left in [None, Some(torn), Some(other_boot)] {
        if let Some(bytes) = &left {
            fs::write(&path, bytes).unwrap();
        }
        let word = word(temp.path());
        let mark = RefusedMark::open(&path, "boot", true, Arc::clone(&word));
        assert_eq!(mark.refused_for_room(), None, "{left:?}");
        assert_eq!(mark.serve_failed(), None, "{left:?}");
        assert!(!mark.note_room());
        assert!(word.has_failed());
        fs::remove_file(temp.path().join("v.run-mark")).unwrap();
    }
}
