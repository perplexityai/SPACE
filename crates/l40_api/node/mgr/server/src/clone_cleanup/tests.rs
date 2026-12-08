use super::*;

#[test]
fn disposal_budget_bounds_work_and_a_retry_finishes_partial_cleanup() {
    let directory = tempfile::tempdir().unwrap();
    for name in ["first", "second", "third"] {
        std::fs::write(directory.path().join(name), b"partial clone").unwrap();
    }
    let root = File::open(directory.path()).unwrap();
    let mut budget = Budget {
        remaining: 1,
        deadline: Instant::now() + Duration::from_secs(60),
    };
    assert!(matches!(
        remove_contents(&root, &mut budget, 0),
        Err(CloneDisposalError::BudgetExhausted)
    ));
    assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 2);
    let mut retry_budget = Budget {
        remaining: 3,
        deadline: Instant::now() + Duration::from_secs(60),
    };
    remove_contents(&root, &mut retry_budget, 0).unwrap();
    assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 0);
}

/// A prepared clone as disposal finds it before cloning finishes: a private
/// cache root with partial contents and an empty run directory.
struct Prepared {
    _temp: tempfile::TempDir,
    root: std::path::PathBuf,
    identity: CloneDirectoryIdentity,
}

impl Prepared {
    fn new() -> Self {
        use std::os::unix::fs::PermissionsExt;
        let temp = tempfile::tempdir().unwrap();
        // The roots are opened without following any symlinked component.
        let root = temp.path().canonicalize().unwrap();
        for directory in ["cache/target", "run/target"] {
            std::fs::create_dir_all(root.join(directory)).unwrap();
        }
        let target = root.join("cache/target");
        std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::write(target.join("partial"), b"partial clone").unwrap();
        let metadata = std::fs::metadata(&target).unwrap();
        Self {
            _temp: temp,
            identity: CloneDirectoryIdentity {
                device: metadata.dev(),
                inode: metadata.ino(),
            },
            root,
        }
    }

    fn intact(&self) -> bool {
        self.root.join("cache/target/partial").is_file() && self.root.join("run/target").is_dir()
    }
}

/// A symlinked directory above either root must not move disposal into the
/// tree it names, even when the caller's identity matches that tree.
#[test]
fn disposal_refuses_cache_and_run_roots_reached_through_a_symlink() {
    for linked in ["cache", "run"] {
        let prepared = Prepared::new();
        let sibling = Prepared::new();
        let link = prepared.root.join("linked");
        std::os::unix::fs::symlink(&sibling.root, &link).unwrap();
        let (cache, run, identity) = if linked == "cache" {
            (
                link.join("cache"),
                prepared.root.join("run"),
                &sibling.identity,
            )
        } else {
            (
                prepared.root.join("cache"),
                link.join("run"),
                &prepared.identity,
            )
        };
        let result = dispose(&cache, &run, "target", Some(identity));
        assert!(
            sibling.intact(),
            "{linked} linked: disposal removed the sibling tree"
        );
        assert!(
            prepared.intact(),
            "{linked} linked: disposal removed its own tree"
        );
        assert!(
            matches!(
                &result,
                Err(CloneDisposalError::Io(error)) if error.kind() == io::ErrorKind::PermissionDenied
            ),
            "{linked}: {result:?}"
        );
    }
}
