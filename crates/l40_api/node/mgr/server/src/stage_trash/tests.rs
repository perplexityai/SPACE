use super::*;
use std::os::unix::fs::{PermissionsExt as _, symlink};

const SANDBOX: &str = "019d84bd-280d-7331-99c6-b63377f3a3a2";

/// A sandbox root with one instance and its trash, as staging creates it.
fn sandbox_with_trash(root: &Path, sandbox: &str) -> PathBuf {
    let instance = root.join(sandbox).join("instance");
    std::fs::create_dir_all(&instance).unwrap();
    let trash = open_trash_dir(&File::open(&instance).unwrap()).unwrap();
    drop(trash);
    instance.join(TRASH_DIR)
}

fn names(entries: &[TrashEntry]) -> Vec<String> {
    let mut names: Vec<_> = entries
        .iter()
        .map(|entry| entry.name.to_str().unwrap().to_string())
        .collect();
    names.sort();
    names
}

#[test]
fn trash_dir_is_private_and_reused() {
    let tmp = tempfile::tempdir().unwrap();
    let trash = sandbox_with_trash(tmp.path(), SANDBOX);
    let meta = std::fs::metadata(&trash).unwrap();
    assert!(meta.is_dir());
    assert_eq!(meta.permissions().mode() & 0o777, 0o700);
    // A second stage opens the same directory.
    let instance = File::open(trash.parent().unwrap()).unwrap();
    open_trash_dir(&instance).unwrap();
}

#[test]
fn trash_dir_refuses_links_files_and_shared_directories() {
    let tmp = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    for planted in ["symlink", "file", "group_writable"] {
        let instance = tmp.path().join(planted);
        std::fs::create_dir(&instance).unwrap();
        let trash = instance.join(TRASH_DIR);
        match planted {
            "symlink" => symlink(outside.path(), &trash).unwrap(),
            "file" => std::fs::write(&trash, b"").unwrap(),
            _ => {
                std::fs::create_dir(&trash).unwrap();
                std::fs::set_permissions(&trash, std::fs::Permissions::from_mode(0o770)).unwrap();
            }
        }
        assert!(
            open_trash_dir(&File::open(&instance).unwrap()).is_err(),
            "{planted}"
        );
    }
}

#[test]
fn scan_lists_trash_of_sandbox_directories_only() {
    let tmp = tempfile::tempdir().unwrap();
    let trash = sandbox_with_trash(tmp.path(), SANDBOX);
    std::fs::write(trash.join("cow.luks.replaced.1.0"), b"old").unwrap();
    std::fs::write(trash.join("snapshot.luks.replaced.1.1"), b"old").unwrap();
    // Not a sandbox ID: never scanned.
    let other = sandbox_with_trash(tmp.path(), "not-a-sandbox");
    std::fs::write(other.join("cow.luks.replaced.1.2"), b"old").unwrap();
    // A sandbox with no trash, and one whose instance is a symlink.
    std::fs::create_dir_all(
        tmp.path()
            .join("019d84bd-280d-7331-99c6-b63377f3a3a3")
            .join("instance"),
    )
    .unwrap();
    let linked = tmp.path().join("019d84bd-280d-7331-99c6-b63377f3a3a4");
    std::fs::create_dir(&linked).unwrap();
    symlink(trash.parent().unwrap(), linked.join("instance")).unwrap();

    let queued = scan(tmp.path(), SCAN_LIMIT).unwrap();
    assert_eq!(
        names(&queued),
        ["cow.luks.replaced.1.0", "snapshot.luks.replaced.1.1"]
    );
    assert!(queued.iter().all(|entry| entry.sandbox == SANDBOX));
    assert_eq!(scan(tmp.path(), 1).unwrap().len(), 1, "limit is honored");
    assert!(
        scan(&tmp.path().join("absent"), SCAN_LIMIT)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn reap_deletes_files_and_leaves_directories() {
    let tmp = tempfile::tempdir().unwrap();
    let trash = sandbox_with_trash(tmp.path(), SANDBOX);
    let outside = tempfile::tempdir().unwrap();
    std::fs::write(outside.path().join("keep"), b"host").unwrap();
    std::fs::write(trash.join("cow.luks.replaced.1.0"), b"old").unwrap();
    symlink(outside.path().join("keep"), trash.join("stray-link")).unwrap();
    std::fs::create_dir(trash.join("unexpected")).unwrap();

    let entry = |name: &str| TrashEntry {
        sandbox: SANDBOX.into(),
        name: name.into(),
    };
    assert_eq!(
        reap(tmp.path(), &entry("cow.luks.replaced.1.0")).unwrap(),
        Outcome::Succeeded
    );
    assert_eq!(
        reap(tmp.path(), &entry("cow.luks.replaced.1.0")).unwrap(),
        Outcome::Absent
    );
    // A symlink is unlinked, never followed.
    assert_eq!(
        reap(tmp.path(), &entry("stray-link")).unwrap(),
        Outcome::Succeeded
    );
    assert_eq!(std::fs::read(outside.path().join("keep")).unwrap(), b"host");
    reap(tmp.path(), &entry("unexpected")).unwrap_err();
    assert!(trash.join("unexpected").is_dir());
    // A deleted instance makes every entry absent.
    std::fs::remove_dir_all(tmp.path().join(SANDBOX)).unwrap();
    assert_eq!(
        reap(tmp.path(), &entry("unexpected")).unwrap(),
        Outcome::Absent
    );
}

#[tokio::test]
async fn reaper_empties_trash_left_before_it_started_and_trash_it_is_woken_for() {
    let tmp = tempfile::tempdir().unwrap();
    let trash = sandbox_with_trash(tmp.path(), SANDBOX);
    // Left by an earlier process.
    std::fs::write(trash.join("cow.luks.replaced.1.0"), b"old").unwrap();
    let shutdown = CancellationToken::new();
    let reaper = tokio::spawn(run_loop(
        tmp.path().to_path_buf(),
        shutdown.clone(),
        Duration::from_millis(1),
        Duration::from_secs(3600),
    ));
    let empty = || std::fs::read_dir(&trash).unwrap().next().is_none();
    let wait_empty = async {
        while !empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), wait_empty)
        .await
        .expect("startup scan reaps existing trash");

    // New trash is reaped after a wake, without waiting for the rescan.
    std::fs::write(trash.join("snapshot.luks.replaced.1.1"), b"old").unwrap();
    wake();
    let wait_empty = async {
        while !empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), wait_empty)
        .await
        .expect("a wake reaps new trash");
    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(10), reaper)
        .await
        .unwrap()
        .unwrap();
}
