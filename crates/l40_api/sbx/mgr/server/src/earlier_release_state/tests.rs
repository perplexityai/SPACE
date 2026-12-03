use std::collections::BTreeMap;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{MetadataExt, PermissionsExt};

use super::*;

/// What a sweep found in the cache root, in [`CacheTally::into_kinds`] order:
/// `None` for a kind it could not count.
type Counts = [Option<u64>; 6];
/// What a sweep found in the run root: non-canonical names, then entries that
/// are not real directories.
type NameCounts = [Option<u64>; 2];

/// The counts [`planted_tree`] plants.
const PLANTED: Counts = [Some(3), Some(4), Some(2), Some(4), Some(0), Some(0)];

fn count(count: KindCount) -> Option<u64> {
    match count {
        KindCount::Counted(count) => Some(count),
        KindCount::Failed { .. } => None,
    }
}

fn counts(tally: CacheTally) -> Counts {
    tally.into_kinds().map(|(_, kind)| count(kind))
}

fn name_counts(tally: SandboxNameTally) -> NameCounts {
    tally
        .into_kinds(RUN_ROOT_NAME_KINDS)
        .map(|(_, kind)| count(kind))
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

/// Plants in `root`, `copies` times over, each shape of entry whose name parses
/// as a sandbox id, beside a canonical directory and names that do not parse.
/// Returns how many of them have a non-canonical name, and how many are not
/// real directories.
fn plant_sandbox_names(root: &Path, copies: u64) -> NameCounts {
    dir(root);
    for _ in 0..copies {
        let id = || uuid::Uuid::now_v7().to_string();
        let canonical = root.join(id());
        dir(&canonical);
        std::fs::write(canonical.join("fc.pid"), b"").unwrap();
        // Non-canonical names: 3.
        dir(&root.join(id().to_uppercase()));
        dir(&root.join(format!("{{{}}}", id())));
        // Not a real directory: 4, one of them also non-canonical.
        std::os::unix::fs::symlink(&canonical, root.join(id())).unwrap();
        std::os::unix::fs::symlink(canonical.join("fc.pid"), root.join(id())).unwrap();
        std::fs::write(root.join(id()), b"").unwrap();
        std::os::unix::fs::symlink(&canonical, root.join(id().to_uppercase())).unwrap();
        // Names that do not parse.
        std::fs::write(root.join(format!("{}.sock", id())), b"").unwrap();
        std::os::unix::fs::symlink(&canonical, root.join(format!(" {}", id()))).unwrap();
    }
    [Some(3 * copies), Some(4 * copies)]
}

/// Sweeps both roots to the end of the run root.
fn sweep_both(
    scan: &mut Sweep,
    cache_root: &Path,
    run_root: &Path,
    budget: usize,
) -> ((Counts, NameCounts), usize) {
    for pass in 1..=10_000 {
        if let Some((cache, run)) = scan.next_pass(cache_root, run_root, budget) {
            return ((counts(cache), name_counts(run)), pass);
        }
    }
    panic!("the sweep did not reach the end of the run root");
}

/// Every path under `root` with its type, size, mode, modification time and,
/// for a file, its contents, or, for a symlink, its target.
fn listing(root: &Path) -> BTreeMap<PathBuf, (u32, u64, i64, i64, Vec<u8>)> {
    let mut listing = BTreeMap::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(path) = pending.pop() {
        let metadata = std::fs::symlink_metadata(&path).unwrap();
        let contents = if metadata.is_file() {
            std::fs::read(&path).unwrap()
        } else if metadata.is_symlink() {
            std::fs::read_link(&path)
                .unwrap()
                .as_os_str()
                .as_bytes()
                .to_vec()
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
    let cache_root = temp.path().join("cache");
    let run_root = temp.path().join("run");
    planted_tree(&cache_root);
    let [noncanonical, not_directory] = plant_sandbox_names(&cache_root, 1);
    let mut cache_planted = PLANTED;
    cache_planted[4..].copy_from_slice(&[noncanonical, not_directory]);
    let planted = (cache_planted, plant_sandbox_names(&run_root, 2));
    let before = listing(temp.path());

    for budget in [1, 7, usize::MAX] {
        let mut scan = Sweep::default();
        let (found, passes) = sweep_both(&mut scan, &cache_root, &run_root, budget);
        assert_eq!(found, planted, "budget {budget}");
        if budget == 1 {
            // One root entry per pass, and the pass that visits a root's last
            // one ends that root.
            assert_eq!(
                passes,
                std::fs::read_dir(&cache_root).unwrap().count()
                    + std::fs::read_dir(&run_root).unwrap().count()
            );
        }
        // The next sweep starts again from the beginning.
        assert_eq!(
            sweep_both(&mut scan, &cache_root, &run_root, budget).0,
            planted,
            "budget {budget}"
        );
    }
    assert_eq!(listing(temp.path()), before);
}

#[test]
fn a_sweep_ends_at_the_greatest_name_each_root_held_at_its_first_pass() {
    // Each row changes one root during a sweep that takes one entry per pass,
    // once the sweep has finished an entry of that root, and adds a name after
    // the greatest the root held. It gives whether the change ran, what that
    // sweep found and what the next one finds.
    let rows = ["cache root", "run root"].map(|row| {
        let temp = tempfile::tempdir().unwrap();
        let cache_root = temp.path().join("cache");
        let run_root = temp.path().join("run");
        let sandboxes = planted_tree(&cache_root);
        plant_sandbox_names(&run_root, 1);
        // In the cache root, two of `snapshot_transfer_binding` and one of
        // `suffixed_gc_staging` go, and one of `snapshot_transfer_binding`
        // comes.
        let visited = sandboxes[0].file_name().unwrap().to_owned();
        let late_snapshot = cache_root
            .join("ffffffff-ffff-7fff-bfff-ffffffffffff/snapshots/d-manual-20260101T000000Z");
        // In the run root, an entry of both kinds comes.
        let late_run_entry = run_root.join("{ffffffff-ffff-7fff-bfff-ffffffffffff}");

        let mut scan = Sweep::default();
        let mut changed = false;
        let mut found = None;
        for _ in 0..10_000 {
            if let Some((cache, run)) = scan.next_pass(&cache_root, &run_root, 1) {
                found = Some((counts(cache), name_counts(run)));
                break;
            }
            if changed {
                continue;
            }
            if row == "cache root"
                && scan.cache.cursor.after.as_deref() == Some(visited.as_os_str())
            {
                std::fs::remove_dir_all(&sandboxes[0]).unwrap();
                dir(&late_snapshot);
                std::fs::write(late_snapshot.join(".transfer.json"), b"{}").unwrap();
                changed = true;
            } else if row == "run root" && scan.run.cursor.after.is_some() {
                std::fs::write(&late_run_entry, b"").unwrap();
                changed = true;
            }
        }
        let next = sweep_both(&mut scan, &cache_root, &run_root, 1).0;
        (row, changed, found, next)
    });
    // What `plant_sandbox_names` plants once.
    let names = [Some(3), Some(4)];
    assert_eq!(
        rows,
        [
            (
                "cache root",
                true,
                Some((PLANTED, names)),
                (
                    [Some(3), Some(3), Some(2), Some(3), Some(0), Some(0)],
                    names
                ),
            ),
            (
                "run root",
                true,
                Some((PLANTED, names)),
                (PLANTED, [Some(4), Some(5)]),
            ),
        ]
    );
}

#[test]
fn a_root_that_disappears_during_a_sweep_fails_it_and_one_missing_when_it_starts_counts_zero() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("cache");
    let mut scan = CacheScan::default();
    assert_eq!(sweep(&mut scan, &root, 1), ([Some(0); 6], 1));

    planted_tree(&root);
    assert!(
        scan.next_pass(&root, 1).is_none(),
        "the sweep takes more than one pass"
    );
    std::fs::remove_dir_all(&root).unwrap();
    assert_eq!(sweep(&mut scan, &root, 1), ([None; 6], 1));
    // The next sweep starts afresh at a root that does not exist.
    assert_eq!(sweep(&mut scan, &root, 1), ([Some(0); 6], 1));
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
            [Some(3), None, Some(2), None, Some(0), Some(0)],
        ),
        (
            |sandboxes| sandboxes[2].join("snapshots/d-manual-20260101T000000Z"),
            0o600,
            [Some(3), None, Some(2), Some(4), Some(0), Some(0)],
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

#[test]
fn a_run_root_that_disappears_during_a_sweep_fails_it_and_one_missing_when_it_starts_counts_zero() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("run");
    let mut scan = RunScan::default();
    assert_eq!(
        scan.next_pass(&root, 1).map(name_counts),
        Some([Some(0); 2])
    );

    plant_sandbox_names(&root, 1);
    assert!(
        scan.next_pass(&root, 1).is_none(),
        "the sweep takes more than one pass"
    );
    std::fs::remove_dir_all(&root).unwrap();
    assert_eq!(scan.next_pass(&root, 1).map(name_counts), Some([None; 2]));
    // The next sweep starts afresh at a root that does not exist.
    assert_eq!(
        scan.next_pass(&root, 1).map(name_counts),
        Some([Some(0); 2])
    );
}

#[test]
fn an_unreadable_run_root_fails_only_its_kinds() {
    let temp = tempfile::tempdir().unwrap();
    let cache_root = temp.path().join("cache");
    let run_root = temp.path().join("run");
    planted_tree(&cache_root);
    let planted = plant_sandbox_names(&run_root, 1);
    let before = listing(temp.path());
    let original = std::fs::metadata(&run_root).unwrap().permissions();
    std::fs::set_permissions(&run_root, std::fs::Permissions::from_mode(0o000)).unwrap();
    // Root bypasses the mode, so there the sweep reads the run root and the
    // planted counts carry the assertion.
    let blocked = std::fs::read_dir(&run_root).is_err();

    let (found, _) = sweep_both(&mut Sweep::default(), &cache_root, &run_root, 7);

    std::fs::set_permissions(&run_root, original).unwrap();
    let expected = if blocked { [None, None] } else { planted };
    assert_eq!(found, (PLANTED, expected));
    assert_eq!(listing(temp.path()), before);
}
