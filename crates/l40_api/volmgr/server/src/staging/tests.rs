use super::*;
use std::os::unix::fs::PermissionsExt;

#[cfg(target_os = "linux")]
#[tokio::test]
async fn nocow_upload_and_shadow_staging_keep_reflinks() {
    let Some(root) = std::env::var_os("SPACE_NOCOW_TEST_BTRFS_DIR") else {
        assert!(
            std::env::var_os("CI").is_none()
                && std::env::var_os("SPACE_CI_REQUIRE_TEST_DEPS").is_none(),
            "CI must provide the disposable NoCoW btrfs fixture"
        );
        eprintln!("not opted in: set SPACE_NOCOW_TEST_BTRFS_DIR to a disposable btrfs directory");
        return;
    };
    let temporary = tempfile::tempdir_in(root).unwrap();
    let src = temporary.path().join("source");
    std::fs::write(&src, []).unwrap();
    assert!(
        std::process::Command::new("chattr")
            .arg("+C")
            .arg(&src)
            .status()
            .unwrap()
            .success()
    );
    let original = vec![7; 8192];
    std::fs::write(&src, &original).unwrap();
    let staged = temporary.path().join("staged");
    assert_eq!(
        reflink_copy(&src, &staged).await.unwrap(),
        StagingMode::Reflink
    );
    let shadow = temporary.path().join("shadow");
    reflink_only(&staged, &shadow).await.unwrap();
    // A subsequent mandatory clone back into a known NoCoW inode fails if
    // either staging path lost its policy. Also prove independent contents.
    let check = temporary.path().join("check");
    std::fs::write(&check, []).unwrap();
    assert!(
        std::process::Command::new("chattr")
            .arg("+C")
            .arg(&check)
            .status()
            .unwrap()
            .success()
    );
    assert!(
        std::process::Command::new("cp")
            .arg("--reflink=always")
            .arg(&shadow)
            .arg(&check)
            .status()
            .unwrap()
            .success()
    );
    std::fs::write(&src, b"modified").unwrap();
    assert_eq!(std::fs::read(&check).unwrap(), original);
}

fn tempdir() -> PathBuf {
    let p = std::env::temp_dir().join(format!("volmgr-staging-test-{}", Uuid::now_v7()));
    std::fs::create_dir_all(&p).unwrap();
    p
}

#[test]
fn ensure_preserves_shared_parents_and_provisioned_permissions() {
    let root = tempdir();
    let nested = root.join("nested/staging");
    let reference = root.join("ordinary-parent");
    std::fs::create_dir(&reference).unwrap();
    let s = StagingDir::ensure(&nested).unwrap();
    assert_eq!(
        std::fs::metadata(nested.parent().unwrap())
            .unwrap()
            .permissions()
            .mode(),
        std::fs::metadata(reference).unwrap().permissions().mode(),
        "creating staging must not restrict shared ancestors"
    );
    assert_eq!(
        std::fs::metadata(&nested).unwrap().permissions().mode() & 0o007,
        0
    );
    for mode in [0o700, 0o750, 0o2770] {
        std::fs::set_permissions(&nested, std::fs::Permissions::from_mode(mode)).unwrap();
        let s2 = StagingDir::ensure(&nested).unwrap();
        assert_eq!(s.root(), s2.root());
        assert_eq!(
            std::fs::metadata(&nested).unwrap().permissions().mode() & 0o7777,
            mode,
            "provisioning owns permissions on an existing directory"
        );
    }
    std::fs::remove_dir_all(&root).expect("remove owned staging fixture");
}

#[tokio::test]
async fn stage_copies_bytes_under_a_fresh_name() {
    let root = tempdir();
    let src = root.join("src");
    std::fs::write(&src, b"hello").unwrap();
    let staging = StagingDir::ensure(root.join("staging")).unwrap();

    let a = staging.stage(&src).await.unwrap();
    let b = staging.stage(&src).await.unwrap();
    assert_ne!(a, b, "each stage call must pick a fresh name");
    assert_eq!(std::fs::read(&a).unwrap(), b"hello");
    assert_eq!(std::fs::read(&b).unwrap(), b"hello");
    std::fs::remove_dir_all(&root).expect("remove owned staging fixture");
}

#[tokio::test]
async fn staged_file_survives_source_unlink() {
    let root = tempdir();
    let src = root.join("src");
    std::fs::write(&src, b"survives").unwrap();
    let staging = StagingDir::ensure(root.join("staging")).unwrap();

    let staged = staging.stage(&src).await.unwrap();
    std::fs::remove_file(&src).unwrap();
    // The whole point of staging: the staged bytes outlive the source.
    assert_eq!(std::fs::read(&staged).unwrap(), b"survives");
    std::fs::remove_dir_all(&root).expect("remove owned staging fixture");
}

#[tokio::test]
async fn stage_fails_loudly_when_source_missing() {
    let root = tempdir();
    let staging = StagingDir::ensure(root.join("staging")).unwrap();
    let missing = root.join("does-not-exist");
    staging.stage(&missing).await.unwrap_err();
    std::fs::remove_dir_all(&root).expect("remove owned staging fixture");
}

#[test]
fn cleanup_orphans_keeps_referenced_and_removes_unreferenced() {
    let staging_dir = tempdir();
    let keep_path = staging_dir.join("keep-this");
    let drop_path = staging_dir.join("drop-this");
    std::fs::write(&keep_path, b"k").unwrap();
    std::fs::write(&drop_path, b"d").unwrap();

    let keep: HashSet<PathBuf> = [keep_path.clone()].into_iter().collect();
    let report = cleanup_orphans(&staging_dir, &keep);
    assert_eq!((report.removed, report.kept, report.failed), (1, 1, 0));
    assert!(keep_path.exists(), "referenced file must be preserved");
    assert!(!drop_path.exists(), "unreferenced file must be removed");
    std::fs::remove_dir_all(&staging_dir).expect("remove owned staging fixture");
}

#[test]
fn cleanup_orphans_tolerates_missing_dir() {
    // No panic if the dir hasn't been created yet (first start before
    // any submit_push has run).
    let missing = std::env::temp_dir().join(format!("volmgr-missing-{}", Uuid::now_v7()));
    let report = cleanup_orphans(&missing, &HashSet::new());
    assert!(report.listing_failed);
    assert_eq!((report.removed, report.kept, report.failed), (0, 0, 0));
}

/// One file of every kind, named by the code that produces it, except the
/// reflink temp: the reflink crate creates and renames that file internally,
/// so the fixture builds its name from the crate's exported prefix. Also
/// holds non-regular entries the sweep has always skipped.
struct NamingFixture {
    root: PathBuf,
    staging: PathBuf,
    staged: PathBuf,
    by_kind: Vec<(StagingFileKind, PathBuf)>,
}

impl NamingFixture {
    async fn new() -> Self {
        let root = tempdir();
        let src = root.join("source");
        std::fs::write(&src, b"source bytes").unwrap();
        let dir = StagingDir::ensure(root.join("staging")).unwrap();
        let staged = dir.stage(&src).await.unwrap();
        let staging = dir.root().to_path_buf();
        let compress = compress_temp_path(&staged);
        let encrypt = pplx_space_aes_gcm_stream::encrypted_sibling(&staged);
        let (_, send) = send_temp_file(&staging).unwrap().keep().unwrap();
        let shadow_source = sparse_shadow_source_path(&staging);
        let shadow_output = sparse_shadow_output_path(&shadow_source);
        let reflink = tempfile::Builder::new()
            .prefix(pplx_space_reflink::TEMPORARY_PREFIX)
            .tempfile_in(&staging)
            .unwrap()
            .keep()
            .unwrap()
            .1;
        let other = staging.join("operator-left-this.txt");
        // A UUID in a form `stage` never writes is not a staged copy.
        let simple_uuid = staging.join(Uuid::now_v7().simple().to_string());
        // A transform sibling of a name that is not a staged copy is not
        // attributable to a job.
        let foreign = compress_temp_path(&staging.join("not-a-staged-copy"));
        for path in [
            &compress,
            &encrypt,
            &shadow_source,
            &shadow_output,
            &other,
            &simple_uuid,
            &foreign,
        ] {
            std::fs::write(path, b"temp").unwrap();
        }
        std::fs::create_dir(staging.join("subdir")).unwrap();
        let by_kind = vec![
            (StagingFileKind::StagedCopy, staged.clone()),
            (StagingFileKind::CompressTemp, compress),
            (StagingFileKind::EncryptTemp, encrypt),
            (StagingFileKind::SendTemp, send),
            (StagingFileKind::SparseShadowTemp, shadow_source),
            (StagingFileKind::SparseShadowTemp, shadow_output),
            (StagingFileKind::ReflinkTemp, reflink),
            (StagingFileKind::Other, other),
            (StagingFileKind::Other, simple_uuid),
            (StagingFileKind::Other, foreign),
        ];
        Self {
            root,
            staging,
            staged,
            by_kind,
        }
    }

    fn expected(&self, kind: StagingFileKind) -> u64 {
        self.by_kind.iter().filter(|(k, _)| *k == kind).count() as u64
    }
}

impl Drop for NamingFixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn set_age(path: &Path, age: std::time::Duration) {
    std::fs::File::options()
        .write(true)
        .open(path)
        .unwrap()
        .set_modified(SystemTime::now() - age)
        .unwrap();
}

fn entries(dir: &Path) -> HashSet<PathBuf> {
    std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect()
}

#[tokio::test]
async fn classify_recognizes_every_producer_name() {
    let fixture = NamingFixture::new().await;
    for (kind, path) in &fixture.by_kind {
        assert_eq!(
            StagingFileKind::classify(path.file_name().unwrap()),
            *kind,
            "{}",
            path.display()
        );
    }
    let covered: HashSet<_> = fixture.by_kind.iter().map(|(kind, _)| *kind).collect();
    assert_eq!(
        covered.len(),
        StagingFileKind::ALL.len(),
        "every kind has a case"
    );
}

#[tokio::test]
async fn sweep_removes_every_unreferenced_regular_file_and_nothing_else() {
    let fixture = NamingFixture::new().await;
    let keep: HashSet<PathBuf> = [fixture.staged.clone()].into_iter().collect();
    let report = cleanup_orphans(&fixture.staging, &keep);

    // The removal rule is unchanged: every regular file not in `keep` goes,
    // whatever its kind; kept files and directories stay.
    let expected: HashSet<_> = [fixture.staged.clone(), fixture.staging.join("subdir")]
        .into_iter()
        .collect();
    assert_eq!(entries(&fixture.staging), expected);
    let removed = fixture.by_kind.len() as u64 - 1;
    assert_eq!(
        (
            report.removed,
            report.kept,
            report.failed,
            report.listing_failed
        ),
        (removed, 1, 0, false)
    );
    for kind in StagingFileKind::ALL {
        let expected = match kind {
            StagingFileKind::StagedCopy => 0,
            kind => fixture.expected(kind),
        };
        assert_eq!(report.removed_by_kind.get(kind), expected, "{kind}");
    }
}

#[test]
fn sweep_bounds_per_file_lines_and_counts_every_removal() {
    let staging_dir = tempdir();
    let files = SWEEP_LOGGED_FILES_LIMIT + 7;
    for _ in 0..files {
        std::fs::write(staging_dir.join(Uuid::now_v7().to_string()), b"x").unwrap();
    }
    let report = cleanup_orphans(&staging_dir, &HashSet::new());
    assert_eq!(report.removed, files as u64);
    assert_eq!(report.files_logged, SWEEP_LOGGED_FILES_LIMIT as u64);
    assert_eq!(std::fs::read_dir(&staging_dir).unwrap().count(), 0);
    std::fs::remove_dir_all(&staging_dir).expect("remove owned staging fixture");
}

#[test]
fn an_unlistable_directory_is_reported_as_unreadable_not_empty() {
    let root = tempdir();
    // A regular file where the directory should be: listing fails for any
    // user, unlike a permission bit.
    let not_a_dir = root.join("staging");
    std::fs::write(&not_a_dir, b"not a directory").unwrap();

    let report = cleanup_orphans(&not_a_dir, &HashSet::new());
    assert!(report.listing_failed);
    assert_eq!((report.removed, report.kept, report.failed), (0, 0, 0));
    assert!(not_a_dir.exists());

    let read = read_inventory(
        &not_a_dir,
        SystemTime::now(),
        &tokio_util::sync::CancellationToken::new(),
    );
    assert!(matches!(read, InventoryRead::Failed(_)), "{read:?}");
    std::fs::remove_dir_all(&root).expect("remove owned staging fixture");
}

#[tokio::test]
async fn inventory_counts_every_file_by_kind_and_changes_nothing() {
    let fixture = NamingFixture::new().await;
    let old = std::time::Duration::from_secs(3600);
    set_age(&fixture.staged, old);
    let before = entries(&fixture.staging);

    let InventoryRead::Read(inventory) = read_inventory(
        &fixture.staging,
        SystemTime::now(),
        &tokio_util::sync::CancellationToken::new(),
    ) else {
        panic!("a listable directory is read");
    };

    assert_eq!(
        entries(&fixture.staging),
        before,
        "the inventory removes nothing"
    );
    for kind in StagingFileKind::ALL {
        assert_eq!(inventory.files.get(kind), fixture.expected(kind), "{kind}");
    }
    assert_eq!(
        inventory.logical_bytes.get(StagingFileKind::StagedCopy),
        b"source bytes".len() as u64
    );
    assert!(inventory.oldest_age_secs.get(StagingFileKind::StagedCopy) >= old.as_secs());
    assert!(inventory.oldest_age_secs.get(StagingFileKind::Other) < old.as_secs());

    let cancelled = tokio_util::sync::CancellationToken::new();
    cancelled.cancel();
    assert!(matches!(
        read_inventory(&fixture.staging, SystemTime::now(), &cancelled),
        InventoryRead::Cancelled
    ));
}

#[tokio::test]
async fn inventory_loop_finishes_only_after_its_read_returns() {
    let shutdown = tokio_util::sync::CancellationToken::new();
    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let release_rx = std::sync::Mutex::new(release_rx);
    let read_returned = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let returned = std::sync::Arc::clone(&read_returned);
    let mut handle = tokio::spawn(run_inventory(
        std::time::Duration::from_millis(1),
        shutdown.clone(),
        move |cancel| {
            let _ = started_tx.send(());
            release_rx.lock().unwrap().recv().unwrap();
            returned.store(true, std::sync::atomic::Ordering::SeqCst);
            if cancel.is_cancelled() {
                InventoryRead::Cancelled
            } else {
                InventoryRead::Read(StagingInventory::default())
            }
        },
    ));
    tokio::task::spawn_blocking(move || started_rx.recv().unwrap())
        .await
        .unwrap();
    shutdown.cancel();
    // The read is blocked until released, so a loop that waits for it is
    // still running however long this bounded wait lasts.
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(100), &mut handle)
            .await
            .is_err(),
        "the loop returned while its read was still running"
    );
    release_tx.send(()).unwrap();
    handle.await.unwrap();
    assert!(read_returned.load(std::sync::atomic::Ordering::SeqCst));
}

#[test]
fn a_read_after_cancellation_returns_cancelled_without_listing() {
    let root = tempdir();
    let empty = root.join("empty");
    std::fs::create_dir(&empty).unwrap();
    let unopenable = root.join("not-a-directory");
    std::fs::write(&unopenable, b"file").unwrap();
    let cancelled = tokio_util::sync::CancellationToken::new();
    cancelled.cancel();
    for dir in [&empty, &unopenable] {
        let read = read_inventory(dir, SystemTime::now(), &cancelled);
        assert!(
            matches!(read, InventoryRead::Cancelled),
            "{}: {read:?}",
            dir.display()
        );
    }
    std::fs::remove_dir_all(&root).expect("remove owned staging fixture");
}
