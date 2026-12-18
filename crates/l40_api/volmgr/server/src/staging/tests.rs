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

#[tokio::test]
async fn orphan_plan_keeps_active_sources_and_their_temporaries() {
    let staging_dir = tempdir();
    let kept = staging_dir.join("0193a1b2-kept");
    let kept_zst = staging_dir.join("0193a1b2-kept.zst.tmp");
    let kept_enc = staging_dir.join("0193a1b2-kept.enc.tmp");
    let orphan = staging_dir.join("0193a1b2-orphan");
    let orphan_zst = staging_dir.join("0193a1b2-orphan.zst.tmp");
    let prefix_lookalike = staging_dir.join("0193a1b2-kept-but-different");
    for path in [
        &kept,
        &kept_zst,
        &kept_enc,
        &orphan,
        &orphan_zst,
        &prefix_lookalike,
    ] {
        std::fs::write(path, b"x").unwrap();
    }
    std::fs::create_dir(staging_dir.join("not-a-file")).unwrap();
    let keep: HashSet<PathBuf> = [kept.clone()].into_iter().collect();

    let plan = plan_orphans(&staging_dir, &keep);
    let mut expected = vec![orphan.clone(), orphan_zst.clone(), prefix_lookalike.clone()];
    expected.sort();
    assert_eq!(plan.paths(), expected);
    assert!(orphan.exists(), "planning must not delete anything");

    let summary = reap_orphans(plan, Duration::ZERO, CancellationToken::new()).await;
    assert_eq!(
        summary,
        ReapSummary {
            removed: 3,
            ..ReapSummary::default()
        }
    );
    for path in [&kept, &kept_zst, &kept_enc] {
        assert!(path.exists(), "{} must be preserved", path.display());
    }
    for path in [&orphan, &orphan_zst, &prefix_lookalike] {
        assert!(!path.exists(), "{} must be removed", path.display());
    }
    std::fs::remove_dir_all(&staging_dir).expect("remove owned staging fixture");
}

#[tokio::test]
async fn orphan_reaper_deletes_only_the_frozen_plan() {
    let staging_dir = tempdir();
    let orphan = staging_dir.join("orphan");
    std::fs::write(&orphan, b"o").unwrap();
    let plan = plan_orphans(&staging_dir, &HashSet::new());

    // A push staged after planning, before its job row exists, is not in the
    // keep-set a fresh listing would build. The frozen plan never sees it.
    let staged_after_plan = staging_dir.join("staged-after-plan");
    std::fs::write(&staged_after_plan, b"new").unwrap();

    let summary = reap_orphans(plan, Duration::ZERO, CancellationToken::new()).await;
    assert_eq!(summary.removed, 1);
    assert!(!orphan.exists());
    assert!(
        staged_after_plan.exists(),
        "files staged after planning survive"
    );
    std::fs::remove_dir_all(&staging_dir).expect("remove owned staging fixture");
}

#[tokio::test]
async fn orphan_reaper_counts_missing_files_and_stops_when_cancelled() {
    let staging_dir = tempdir();
    for name in ["a", "b", "c"] {
        std::fs::write(staging_dir.join(name), b"x").unwrap();
    }
    let plan = plan_orphans(&staging_dir, &HashSet::new());
    std::fs::remove_file(staging_dir.join("a")).unwrap();
    let summary = reap_orphans(plan, Duration::ZERO, CancellationToken::new()).await;
    assert_eq!(
        summary,
        ReapSummary {
            removed: 2,
            already_gone: 1,
            ..ReapSummary::default()
        }
    );

    for name in ["d", "e", "f"] {
        std::fs::write(staging_dir.join(name), b"x").unwrap();
    }
    let plan = plan_orphans(&staging_dir, &HashSet::new());
    let cancel = CancellationToken::new();
    let reaper = tokio::spawn(reap_orphans(
        plan,
        Duration::from_secs(3600),
        cancel.clone(),
    ));
    tokio::time::timeout(Duration::from_secs(5), async {
        while staging_dir.join("d").exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the first file is deleted without waiting for the pause");
    cancel.cancel();
    let summary = tokio::time::timeout(Duration::from_secs(5), reaper)
        .await
        .expect("cancel interrupts the pause")
        .unwrap();
    assert_eq!(
        summary,
        ReapSummary {
            removed: 1,
            remaining: 2,
            ..ReapSummary::default()
        }
    );
    assert!(staging_dir.join("e").exists() && staging_dir.join("f").exists());
    std::fs::remove_dir_all(&staging_dir).expect("remove owned staging fixture");
}

#[test]
fn orphan_plan_tolerates_missing_dir() {
    // No panic if the dir hasn't been created yet (first start before
    // any submit_push has run).
    let missing = std::env::temp_dir().join(format!("volmgr-missing-{}", Uuid::now_v7()));
    assert!(plan_orphans(&missing, &HashSet::new()).is_empty());
}
