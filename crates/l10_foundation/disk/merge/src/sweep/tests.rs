use std::collections::BTreeSet;
use std::fs;
use std::os::unix::fs::symlink;

use tempfile::TempDir;
use uuid::Uuid;

use crate::job::{self, Job};
use crate::{
    JOB_FILE, Named, Swept, merged_file_name, merged_temporary_name, sweep_merged_files,
    sweep_temporary_files,
};

fn id(n: u128) -> Uuid {
    Uuid::from_u128(0xabcd_0000 + n)
}

/// The final and the temporary name of the merged file of layer `n`.
fn names(n: u128) -> [String; 2] {
    let file = merged_file_name(id(n));
    let temporary = merged_temporary_name(&file);
    [file, temporary]
}

fn all_names(layers: &[u128]) -> Vec<String> {
    layers.iter().flat_map(|n| names(*n)).collect()
}

fn directory_with(layers: &[u128]) -> TempDir {
    let directory = tempfile::tempdir().unwrap();
    for name in all_names(layers) {
        fs::write(directory.path().join(name), b"layer").unwrap();
    }
    directory
}

fn on_disk(directory: &TempDir) -> BTreeSet<String> {
    fs::read_dir(directory.path())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect()
}

fn sweep(directory: &TempDir, answer: Named) -> Swept {
    let swept = sweep_merged_files(directory.path(), |_| answer).unwrap();
    assert!(swept.failed.is_empty(), "{:?}", swept.failed);
    swept
}

#[test]
fn a_file_that_nothing_names_is_removed() {
    let directory = directory_with(&[1]);

    let swept = sweep(&directory, Named::No);

    assert_eq!(swept.removed, all_names(&[1]));
    assert_eq!(swept.kept, Vec::<String>::new());
    assert_eq!(on_disk(&directory), BTreeSet::new());
}

fn assert_all_kept(directory: &TempDir, answer: Named) {
    let before = on_disk(directory);

    let swept = sweep(directory, answer);

    assert_eq!(swept.removed, Vec::<String>::new());
    assert_eq!(swept.kept, all_names(&[1, 2]));
    assert_eq!(on_disk(directory), before);
}

#[test]
fn a_file_that_is_named_is_kept() {
    assert_all_kept(&directory_with(&[1, 2]), Named::Yes);
}

#[test]
fn a_file_that_may_be_named_is_kept() {
    assert_all_kept(&directory_with(&[1, 2]), Named::NotKnown);
}

#[test]
fn the_merged_layer_and_the_run_of_the_job_are_kept() {
    let directory = directory_with(&[1, 2, 3, 4]);
    let job = Job::planned(id(100), vec![id(2), id(3)], id(1));
    job::write(directory.path(), &job).unwrap();
    let written = fs::read(directory.path().join(JOB_FILE)).unwrap();
    let mut asked = Vec::new();

    let swept = sweep_merged_files(directory.path(), |layer| {
        asked.push(layer);
        Named::No
    })
    .unwrap();

    assert_eq!(asked, [id(4)]);
    assert_eq!(swept.removed, all_names(&[4]));
    assert_eq!(swept.kept, all_names(&[1, 2, 3]));
    assert_eq!(fs::read(directory.path().join(JOB_FILE)).unwrap(), written);
}

fn assert_job_file_keeps_all(content: &str) {
    let directory = directory_with(&[1, 2]);
    fs::write(directory.path().join(JOB_FILE), content).unwrap();

    assert_all_kept(&directory, Named::No);

    let after = fs::read_to_string(directory.path().join(JOB_FILE)).unwrap();
    assert_eq!(after, content);
}

#[test]
fn a_job_file_of_an_older_version_keeps_every_file() {
    assert_job_file_keeps_all(r#"{"version":3}"#);
}

#[test]
fn a_job_file_of_a_newer_version_keeps_every_file() {
    assert_job_file_keeps_all(r#"{"version":5}"#);
}

#[test]
fn a_broken_job_file_keeps_every_file() {
    assert_job_file_keeps_all("not a job");
}

#[test]
fn a_job_file_that_fails_to_read_keeps_every_file() {
    let directory = directory_with(&[1, 2]);
    fs::create_dir(directory.path().join(JOB_FILE)).unwrap();

    assert_all_kept(&directory, Named::No);
}

#[test]
fn a_link_or_a_directory_with_a_merged_name_is_left() {
    let outside = tempfile::tempdir().unwrap();
    let target = outside.path().join("target");
    fs::write(&target, b"not ours").unwrap();
    let directory = directory_with(&[3]);
    let link = directory.path().join(merged_file_name(id(1)));
    symlink(&target, &link).unwrap();
    let inner = directory.path().join(merged_file_name(id(2)));
    fs::create_dir(&inner).unwrap();

    let swept = sweep(&directory, Named::No);

    assert_eq!(swept.removed, all_names(&[3]));
    assert_eq!(swept.kept, Vec::<String>::new());
    assert!(link.symlink_metadata().unwrap().is_symlink());
    assert!(inner.is_dir());
    assert_eq!(fs::read(&target).unwrap(), b"not ours");
}

#[test]
fn other_names_stay() {
    let directory = tempfile::tempdir().unwrap();
    let text = id(1).to_string();
    let others = [
        JOB_FILE.to_owned(),
        "merge-job.json.tmp".to_owned(),
        "1.layer".to_owned(),
        format!("{text}.layer"),
        format!("merge-{text}"),
        format!("merge-{text}.layer.bak"),
        format!("merge-{text}.layer.tmp.tmp"),
        format!("merge-{}.layer", text.to_uppercase()),
        format!("merge-{}.layer", id(1).simple()),
        format!("merge-{}.layer.tmp", id(1).braced()),
    ];
    for name in &others {
        fs::write(directory.path().join(name), b"other").unwrap();
    }

    let swept = sweep(&directory, Named::No);

    assert_eq!(swept.removed, Vec::<String>::new());
    assert_eq!(swept.kept, Vec::<String>::new());
    assert_eq!(on_disk(&directory), others.into_iter().collect());
}

#[test]
fn a_second_sweep_removes_nothing_more() {
    let directory = directory_with(&[1, 2]);
    let answer = |layer| {
        if layer == id(1) {
            Named::No
        } else {
            Named::Yes
        }
    };
    sweep_merged_files(directory.path(), answer).unwrap();
    let after = on_disk(&directory);

    let swept = sweep_merged_files(directory.path(), answer).unwrap();

    assert_eq!(swept.removed, Vec::<String>::new());
    assert_eq!(swept.kept, all_names(&[2]));
    assert!(swept.failed.is_empty());
    assert_eq!(on_disk(&directory), after);
}

#[test]
fn a_directory_that_is_not_there_has_nothing_to_sweep() {
    let directory = tempfile::tempdir().unwrap();

    let swept = sweep_merged_files(&directory.path().join("gone"), |_| Named::No).unwrap();

    assert_eq!(swept.removed, Vec::<String>::new());
    assert_eq!(swept.kept, Vec::<String>::new());
    assert!(swept.failed.is_empty());
}

#[test]
fn a_file_that_cannot_be_removed_does_not_stop_the_others() {
    let directory = directory_with(&[1, 2]);
    let [stuck, temporary] = names(1);
    let path = directory.path().join(&stuck);

    // A directory in the place of a listed file fails the removal.
    let swept = sweep_merged_files(directory.path(), |layer| {
        if layer == id(1) {
            fs::remove_file(&path).unwrap();
            fs::create_dir(&path).unwrap();
        }
        Named::No
    })
    .unwrap();

    let failed: Vec<&String> = swept.failed.iter().map(|(name, _)| name).collect();
    assert_eq!(failed, [&stuck]);
    let [second, second_temporary] = names(2);
    assert_eq!(swept.removed, [temporary, second, second_temporary]);
}

#[test]
fn a_file_that_is_gone_before_its_removal_is_in_no_list() {
    let directory = directory_with(&[1]);
    let [gone, temporary] = names(1);
    let path = directory.path().join(&gone);

    // The file goes after the listing and before the sweep removes it.
    let swept = sweep_merged_files(directory.path(), |_| {
        fs::remove_file(&path).unwrap();
        Named::No
    })
    .unwrap();

    assert_eq!(swept.removed, [temporary]);
    assert_eq!(swept.kept, Vec::<String>::new());
    assert!(swept.failed.is_empty(), "{:?}", swept.failed);
    assert_eq!(on_disk(&directory), BTreeSet::new());
}

#[test]
fn a_merge_planned_after_the_listing_keeps_its_files() {
    let directory = directory_with(&[1]);
    let path = directory.path().to_owned();
    super::AFTER_LISTING.set(Some(Box::new(move || {
        let job = Job::planned(id(100), vec![id(3), id(4)], id(2));
        job::write(&path, &job).unwrap();
        for name in names(2) {
            fs::write(path.join(name), b"layer").unwrap();
        }
    })));

    let swept = sweep(&directory, Named::No);

    assert_eq!(swept.removed, all_names(&[1]));
    let mut left: BTreeSet<String> = all_names(&[2]).into_iter().collect();
    left.insert(JOB_FILE.to_owned());
    assert_eq!(on_disk(&directory), left);
}

#[test]
fn only_the_temporary_files_of_helpers_are_swept() {
    let directory = directory_with(&[1, 2]);
    fs::write(directory.path().join("other.tmp"), b"not a merged file").unwrap();

    let swept = sweep_temporary_files(directory.path()).unwrap();

    assert_eq!(swept.removed, [names(1)[1].clone(), names(2)[1].clone()]);
    let left = [
        names(1)[0].clone(),
        names(2)[0].clone(),
        "other.tmp".to_owned(),
    ];
    assert_eq!(on_disk(&directory), left.into());
}

/// The test holds the lock, as a helper that writes does.
#[test]
fn no_temporary_file_is_swept_while_the_directory_is_locked() {
    let directory = directory_with(&[1]);
    let helper = fs::File::open(directory.path()).unwrap();
    helper.lock().unwrap();

    let swept = sweep_temporary_files(directory.path()).unwrap();

    assert_eq!(swept.removed, Vec::<String>::new());
    assert_eq!(on_disk(&directory), all_names(&[1]).into_iter().collect());

    helper.unlock().unwrap();
    let swept = sweep_temporary_files(directory.path()).unwrap();
    assert_eq!(swept.removed, [names(1)[1].clone()]);
}
