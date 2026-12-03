use std::collections::BTreeMap;
use std::os::unix::fs::{MetadataExt, PermissionsExt};

use super::*;

/// What a sweep found, in [`CacheTally::into_kinds`] order: `None` for a kind
/// it could not count.
type Counts = [Option<u64>; 4];

/// The counts [`planted_tree`] plants.
const PLANTED: Counts = [Some(3), Some(4), Some(2), Some(4)];

fn counts(tally: CacheTally) -> Counts {
    tally.into_kinds().map(|(_, count)| match count {
        KindCount::Counted(count) => Some(count),
        KindCount::Failed { .. } => None,
    })
}

fn sweep(scan: &mut CacheScan, root: &Path, budget: usize) -> (Counts, usize) {
    for pass in 1..=10_000 {
        if let Some(tally) = scan.next_pass(root, budget) {
            return (counts(tally), pass);
        }
    }
    panic!("the sweep did not reach the end of the root");
}

fn artifact_id() -> uuid::Uuid {
    uuid::Uuid::now_v7()
}

fn dir(path: &Path) {
    std::fs::create_dir_all(path).unwrap();
}

/// A cache root holding [`PLANTED`] of each kind, beside the current shapes
/// and names that are not quite a kind. Returns the sandbox directories.
fn planted_tree(root: &Path) -> Vec<PathBuf> {
    let sandboxes: Vec<PathBuf> = (0..5)
        .map(|_| root.join(uuid::Uuid::now_v7().to_string()))
        .collect();
    for sandbox in &sandboxes {
        dir(&sandbox.join("instance"));
        dir(&sandbox.join("snapshot"));
        std::fs::write(sandbox.join("metadata.json"), b"{}").unwrap();
        for name in ["d-manual-20260101T000000Z", "f-10m-20260101T000000Z"] {
            let snapshot = sandbox.join("snapshots").join(name);
            dir(&snapshot);
            std::fs::write(snapshot.join("metadata.json"), b"{}").unwrap();
        }
    }

    // snapshot_import_staging: 3.
    for _ in 0..3 {
        dir(&root.join(format!(
            ".snapshot-import-{}_{}",
            uuid::Uuid::now_v7(),
            uuid::Uuid::now_v7()
        )));
    }
    dir(&root.join(".snapshot-import-not-owned"));
    // A transfer id that is a UUID, but not a version 7 one.
    dir(&root.join(format!(
        ".snapshot-import-{}_0b1f6a2c-3d4e-4f50-8a6b-7c8d9e0f1a2b",
        uuid::Uuid::now_v7()
    )));
    std::fs::write(
        root.join(format!(
            ".snapshot-import-{}_{}",
            uuid::Uuid::now_v7(),
            uuid::Uuid::now_v7()
        )),
        b"",
    )
    .unwrap();

    // snapshot_transfer_binding: 4.
    for (sandbox, name) in [
        (0, "d-manual-20260101T000000Z"),
        (0, "f-10m-20260101T000000Z"),
        (2, "d-manual-20260101T000000Z"),
        (4, "f-10m-20260101T000000Z"),
    ] {
        std::fs::write(
            sandboxes[sandbox]
                .join("snapshots")
                .join(name)
                .join(".transfer.json"),
            b"{}",
        )
        .unwrap();
    }
    let staged = sandboxes[1]
        .join("snapshots")
        .join(format!(".gc-pending-{}", artifact_id()));
    dir(&staged);
    std::fs::write(staged.join(".transfer.json"), b"{}").unwrap();
    dir(&sandboxes[3].join("snapshots/d-manual-20260101T000000Z/.transfer.json"));

    // unscoped_restore_metadata_staging: 2.
    for _ in 0..2 {
        dir(&root.join(format!(".{}.restore-metadata", uuid::Uuid::now_v7())));
    }
    dir(&root.join(format!(
        ".{}.restore-{}",
        uuid::Uuid::now_v7(),
        uuid::Uuid::now_v7()
    )));

    // suffixed_gc_staging: 4.
    dir(&sandboxes[0].join(format!("snapshot.gc-pending-{}", artifact_id())));
    dir(&sandboxes[1].join("snapshots").join(format!(
        "d-manual-20260101T000000Z.gc-pending-{}",
        artifact_id()
    )));
    dir(&sandboxes[2].join("snapshots").join(format!(
        "f-1h-20260101T000000Z.gc-pending-{}",
        artifact_id()
    )));
    dir(&sandboxes[3]
        .join("template-snapshot-staging")
        .join(format!("build.gc-pending-{}", artifact_id())));
    dir(&sandboxes[4].join(format!(".gc-pending-{}", artifact_id())));
    dir(&sandboxes[4]
        .join("template-snapshot-staging")
        .join(format!(".gc-pending-{}", artifact_id())));
    dir(&sandboxes[4].join("snapshots/d-run.gc-pending-1"));
    dir(&root
        .join(".fork-copies")
        .join(format!("x.gc-pending-{}", artifact_id())));

    sandboxes
}

/// Every path under `root` with its type, size, mode, modification time and,
/// for a file, its contents.
fn listing(root: &Path) -> BTreeMap<PathBuf, (u32, u64, i64, i64, Vec<u8>)> {
    let mut listing = BTreeMap::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(path) = pending.pop() {
        let metadata = std::fs::symlink_metadata(&path).unwrap();
        let contents = if metadata.is_file() {
            std::fs::read(&path).unwrap()
        } else {
            Vec::new()
        };
        if metadata.is_dir() {
            for entry in std::fs::read_dir(&path).unwrap() {
                pending.push(entry.unwrap().path());
            }
        }
        listing.insert(
            path,
            (
                metadata.mode(),
                metadata.len(),
                metadata.mtime(),
                metadata.mtime_nsec(),
                contents,
            ),
        );
    }
    listing
}

#[test]
fn a_sweep_counts_each_kind_once_however_many_passes_it_takes_and_changes_nothing() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    planted_tree(root);
    let before = listing(root);

    for budget in [1, 7, usize::MAX] {
        let mut scan = CacheScan::default();
        let (found, passes) = sweep(&mut scan, root, budget);
        assert_eq!(found, PLANTED, "budget {budget}");
        if budget == 1 {
            // One root entry per pass, and the pass that visits the last one
            // ends the sweep.
            assert_eq!(passes, std::fs::read_dir(root).unwrap().count());
        }
        // The next sweep starts again from the beginning.
        assert_eq!(sweep(&mut scan, root, budget).0, PLANTED, "budget {budget}");
    }
    assert_eq!(listing(root), before);
}

#[test]
fn a_sweep_ends_at_the_greatest_name_the_root_held_when_it_started() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let sandboxes = planted_tree(root);
    // Two of `snapshot_transfer_binding` and one of `suffixed_gc_staging`.
    let visited = sandboxes[0].file_name().unwrap().to_owned();
    let late = root.join("ffffffff-ffff-7fff-bfff-ffffffffffff");
    let late_snapshot = late.join("snapshots/d-manual-20260101T000000Z");

    let mut scan = CacheScan::default();
    let mut changed = false;
    let mut found = None;
    for _ in 0..10_000 {
        if let Some(tally) = scan.next_pass(root, 1) {
            found = Some(counts(tally));
            break;
        }
        if !changed && scan.after.as_deref() == Some(visited.as_os_str()) {
            std::fs::remove_dir_all(&sandboxes[0]).unwrap();
            dir(&late_snapshot);
            std::fs::write(late_snapshot.join(".transfer.json"), b"{}").unwrap();
            changed = true;
        }
    }
    assert!(changed, "the sweep visited the sandbox it then lost");
    assert_eq!(found, Some(PLANTED));
    assert_eq!(
        sweep(&mut scan, root, 1).0,
        [Some(3), Some(3), Some(2), Some(3)]
    );
}

#[test]
fn a_root_that_disappears_during_a_sweep_fails_it_and_one_missing_when_it_starts_counts_zero() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("cache");
    let mut scan = CacheScan::default();
    assert_eq!(sweep(&mut scan, &root, 1), ([Some(0); 4], 1));

    planted_tree(&root);
    assert!(
        scan.next_pass(&root, 1).is_none(),
        "the sweep takes more than one pass"
    );
    std::fs::remove_dir_all(&root).unwrap();
    assert_eq!(sweep(&mut scan, &root, 1), ([None; 4], 1));
    // The next sweep starts afresh at a root that does not exist.
    assert_eq!(sweep(&mut scan, &root, 1), ([Some(0); 4], 1));
}

#[test]
fn an_unreadable_directory_fails_only_the_kinds_counted_in_it() {
    /// The directory to make unreadable, its mode, and what a sweep finds when
    /// the mode keeps this process out.
    type Row = (fn(&[PathBuf]) -> PathBuf, u32, Counts);
    let rows: [Row; 3] = [
        (
            |sandboxes| sandboxes[2].join("snapshots"),
            0o000,
            [Some(3), None, Some(2), None],
        ),
        (
            |sandboxes| sandboxes[2].join("snapshots/d-manual-20260101T000000Z"),
            0o600,
            [Some(3), None, Some(2), Some(4)],
        ),
        // node-manager's private capture stage is not a snapshot.
        (
            |sandboxes| {
                let stage = sandboxes[1].join(format!(
                    "snapshots/.encrypted-capture-{}",
                    uuid::Uuid::now_v7()
                ));
                dir(&stage);
                std::fs::write(stage.join(".transfer.json"), b"{}").unwrap();
                stage
            },
            0o000,
            PLANTED,
        ),
    ];
    for (unreadable, mode, expected) in rows {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let path = unreadable(&planted_tree(root));
        let before = listing(root);
        let original = std::fs::metadata(&path).unwrap().permissions();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
        // Root bypasses the mode, so there the sweep reads the directory and
        // the planted counts carry the assertion.
        let blocked = std::fs::symlink_metadata(path.join(".transfer.json"))
            .is_err_and(|error| error.kind() != std::io::ErrorKind::NotFound);

        let (found, _) = sweep(&mut CacheScan::default(), root, 7);

        std::fs::set_permissions(&path, original).unwrap();
        let expected = if blocked { expected } else { PLANTED };
        assert_eq!(found, expected, "{}", path.display());
        assert_eq!(listing(root), before);
    }
}
