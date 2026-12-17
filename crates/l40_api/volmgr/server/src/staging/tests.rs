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
    assert_eq!(report, SweepReport::default());
}

/// One file of every kind, each named by the code that produces it, plus
/// non-regular entries the sweep has always skipped.
struct ProducerFixture {
    root: PathBuf,
    staging: PathBuf,
    staged: PathBuf,
    by_kind: Vec<(StagingFileKind, PathBuf)>,
}

impl ProducerFixture {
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
        let shadow = sparse_shadow_source_path(&staging);
        let reflink = tempfile::Builder::new()
            .prefix(pplx_space_reflink::TEMPORARY_PREFIX)
            .tempfile_in(&staging)
            .unwrap()
            .keep()
            .unwrap()
            .1;
        let other = staging.join("operator-left-this.txt");
        for path in [&compress, &encrypt, &shadow, &other] {
            std::fs::write(path, b"temp").unwrap();
        }
        // A transform sibling of a name that is not a staged copy is not
        // attributable to a job.
        let foreign = compress_temp_path(&staging.join("not-a-staged-copy"));
        std::fs::write(&foreign, b"temp").unwrap();
        std::fs::create_dir(staging.join("subdir")).unwrap();
        let by_kind = vec![
            (StagingFileKind::StagedCopy, staged.clone()),
            (StagingFileKind::CompressTemp, compress),
            (StagingFileKind::EncryptTemp, encrypt),
            (StagingFileKind::SendTemp, send),
            (StagingFileKind::SparseShadowTemp, shadow),
            (StagingFileKind::ReflinkTemp, reflink),
            (StagingFileKind::Other, other),
            (StagingFileKind::Other, foreign),
        ];
        Self {
            root,
            staging,
            staged,
            by_kind,
        }
    }

    fn set_age(&self, path: &Path, age: std::time::Duration) {
        std::fs::File::options()
            .write(true)
            .open(path)
            .unwrap()
            .set_modified(SystemTime::now() - age)
            .unwrap();
    }
}

impl Drop for ProducerFixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

#[tokio::test]
async fn classify_recognizes_every_producer_name() {
    let fixture = ProducerFixture::new().await;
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
        "every kind has a producer case"
    );
}

#[tokio::test]
async fn sweep_removes_every_unreferenced_regular_file_and_nothing_else() {
    let fixture = ProducerFixture::new().await;
    let keep: HashSet<PathBuf> = [fixture.staged.clone()].into_iter().collect();
    let report = cleanup_orphans(&fixture.staging, &keep);

    // The removal rule is unchanged: every regular file not in `keep` goes,
    // whatever its kind; kept files and directories stay.
    let mut left: Vec<_> = std::fs::read_dir(&fixture.staging)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    left.sort();
    let mut expected = vec![fixture.staged.clone(), fixture.staging.join("subdir")];
    expected.sort();
    assert_eq!(left, expected);
    let removed = fixture.by_kind.len() as u64 - 1;
    assert_eq!(
        (report.removed, report.kept, report.failed),
        (removed, 1, 0)
    );
    assert_eq!(report.removed_by_kind.get(StagingFileKind::StagedCopy), 0);
    assert_eq!(report.removed_by_kind.get(StagingFileKind::Other), 2);
    for kind in &StagingFileKind::ALL[1..6] {
        assert_eq!(report.removed_by_kind.get(*kind), 1, "{kind}");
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

#[tokio::test]
async fn census_never_removes_and_counts_only_old_unreferenced_job_files() {
    let fixture = ProducerFixture::new().await;
    let threshold = std::time::Duration::from_secs(600);
    let old = threshold * 2;
    // An old staged copy a live job references, with its transform temps.
    for (kind, path) in &fixture.by_kind {
        if *kind != StagingFileKind::Other {
            fixture.set_age(path, old);
        }
    }
    // An old orphaned staged copy and its compress temp.
    let orphan = fixture.staging.join(Uuid::now_v7().to_string());
    std::fs::write(&orphan, b"orphan").unwrap();
    fixture.set_age(&orphan, old);
    let orphan_temp = compress_temp_path(&orphan);
    std::fs::write(&orphan_temp, b"orphan").unwrap();
    fixture.set_age(&orphan_temp, old);
    // A fresh unreferenced staged copy: its submission has not committed yet.
    let fresh = fixture.staging.join(Uuid::now_v7().to_string());
    std::fs::write(&fresh, b"fresh").unwrap();

    let before: HashSet<_> = std::fs::read_dir(&fixture.staging)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    let active: HashSet<PathBuf> = [fixture.staged.clone()].into_iter().collect();
    let census = census(
        &fixture.staging,
        SystemTime::now(),
        threshold,
        &tokio_util::sync::CancellationToken::new(),
        || Some(active),
    )
    .unwrap();
    let after: HashSet<_> = std::fs::read_dir(&fixture.staging)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    assert_eq!(before, after, "the census never changes the directory");

    let unreferenced = census.unreferenced_files.unwrap();
    assert_eq!(unreferenced.get(StagingFileKind::StagedCopy), 1);
    assert_eq!(unreferenced.get(StagingFileKind::CompressTemp), 1);
    assert_eq!(unreferenced.get(StagingFileKind::EncryptTemp), 0);
    assert_eq!(census.files.get(StagingFileKind::StagedCopy), 3);
    assert_eq!(census.files.get(StagingFileKind::Other), 2);
    assert!(census.oldest_age_secs.get(StagingFileKind::SendTemp) >= old.as_secs());
    assert!(census.oldest_age_secs.get(StagingFileKind::Other) < threshold.as_secs());
}

#[tokio::test]
async fn census_reads_jobs_only_for_old_job_files_and_tolerates_a_busy_database() {
    let fixture = ProducerFixture::new().await;
    let cancel = tokio_util::sync::CancellationToken::new();
    let threshold = std::time::Duration::from_secs(600);
    let fresh = census(
        &fixture.staging,
        SystemTime::now(),
        threshold,
        &cancel,
        || panic!("a directory without old job-owned files must not read jobs"),
    )
    .unwrap();
    assert_eq!(fresh.unreferenced_files, Some(KindCounts::default()));

    fixture.set_age(&fixture.staged, threshold * 2);
    let busy = census(
        &fixture.staging,
        SystemTime::now(),
        threshold,
        &cancel,
        || None,
    )
    .unwrap();
    assert_eq!(busy.unreferenced_files, None);
    assert_eq!(busy.files.get(StagingFileKind::StagedCopy), 1);

    cancel.cancel();
    assert!(
        census(
            &fixture.staging,
            SystemTime::now(),
            threshold,
            &cancel,
            || None
        )
        .is_none()
    );
}
