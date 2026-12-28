use std::os::unix::fs::symlink;
use std::time::SystemTime;

use super::*;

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
