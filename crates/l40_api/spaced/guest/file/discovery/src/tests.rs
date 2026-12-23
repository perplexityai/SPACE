use super::*;

struct Collect {
    root: PathBuf,
    paths: Vec<String>,
}

impl Visitor for Collect {
    fn describe(&self, path: &Path, _: &Metadata) -> Result<FileInfo, Status> {
        Ok(FileInfo {
            path: path
                .strip_prefix(&self.root)
                .unwrap_or(path)
                .to_string_lossy()
                .replace('\\', "/"),
            ..Default::default()
        })
    }
    fn io_status(&self, error: io::Error) -> Status {
        Status::internal(error.to_string())
    }
    fn cancelled(&self) -> bool {
        false
    }
    fn deliver(&mut self, entry: FileInfo) -> Result<(), Status> {
        self.paths.push(entry.path);
        Ok(())
    }
}

fn walk(root: &Path, request: WalkRequest) -> (Vec<String>, WalkSummary) {
    let mut collect = Collect {
        root: root.to_path_buf(),
        paths: Vec::new(),
    };
    let summary = Walk::new(&request)
        .unwrap()
        .run(root, &mut collect)
        .unwrap();
    collect.paths.sort();
    (collect.paths, summary)
}

fn tree() -> tempfile::TempDir {
    let root = tempfile::tempdir().unwrap();
    for directory in ["src/deep", "vendor/src"] {
        std::fs::create_dir_all(root.path().join(directory)).unwrap();
    }
    for file in ["a.rs", "src/b.rs", "src/deep/c.rs", "vendor/src/d.rs"] {
        std::fs::write(root.path().join(file), file).unwrap();
    }
    root
}

#[test]
fn a_walk_returns_what_its_request_selects() {
    let root = tree();
    let strings = |values: &[&str]| values.iter().map(ToString::to_string).collect::<Vec<_>>();
    let all = [
        "a.rs",
        "src",
        "src/b.rs",
        "src/deep",
        "src/deep/c.rs",
        "vendor",
        "vendor/src",
        "vendor/src/d.rs",
    ];
    let cases: [(WalkRequest, &[&str]); 5] = [
        (WalkRequest::default(), &all),
        (
            WalkRequest {
                depth: Some(1),
                ..Default::default()
            },
            &["a.rs", "src", "vendor"],
        ),
        (
            WalkRequest {
                patterns: strings(&["*.rs"]),
                ..Default::default()
            },
            &["a.rs"],
        ),
        (
            WalkRequest {
                patterns: strings(&["**/*.rs"]),
                exclude_names: strings(&["vendor"]),
                ..Default::default()
            },
            &["a.rs", "src/b.rs", "src/deep/c.rs"],
        ),
        (
            WalkRequest {
                exclude_names: strings(&["src"]),
                ..Default::default()
            },
            &["a.rs", "vendor"],
        ),
    ];
    for (request, expected) in cases {
        let (paths, summary) = walk(root.path(), request.clone());
        assert_eq!(paths, expected, "{request:?}");
        assert!(!summary.truncated, "{request:?}");
    }
}

#[test]
fn a_bound_reports_truncation_only_when_it_left_something_out() {
    let root = tree();
    for (max_results, max_scanned, truncated) in [
        (Some(7), None, true),
        (Some(8), None, false),
        (None, Some(7), true),
        (None, Some(8), false),
        (Some(u32::MAX), Some(u32::MAX), false),
    ] {
        let (paths, summary) = walk(
            root.path(),
            WalkRequest {
                max_results,
                max_scanned,
                ..Default::default()
            },
        );
        assert_eq!(
            (summary.truncated, paths.len()),
            (truncated, if truncated { 7 } else { 8 }),
            "{max_results:?} {max_scanned:?}"
        );
    }
}

#[test]
fn a_walk_rejects_bounds_and_names_that_select_nothing() {
    for request in [
        WalkRequest {
            depth: Some(0),
            ..Default::default()
        },
        WalkRequest {
            max_results: Some(0),
            ..Default::default()
        },
        WalkRequest {
            max_scanned: Some(0),
            ..Default::default()
        },
        WalkRequest {
            exclude_names: vec!["a/b".into()],
            ..Default::default()
        },
        WalkRequest {
            patterns: vec!["../*".into()],
            ..Default::default()
        },
    ] {
        let error = Walk::new(&request).err().expect("refused");
        assert_eq!(error.code(), tonic::Code::InvalidArgument, "{request:?}");
    }
}

#[cfg(unix)]
#[test]
fn a_walk_lists_symlinks_without_descending() {
    let root = tree();
    let outside = tree();
    std::os::unix::fs::symlink(outside.path(), root.path().join("link")).unwrap();
    let (paths, _) = walk(root.path(), WalkRequest::default());
    assert!(paths.contains(&"link".to_owned()));
    assert!(!paths.iter().any(|path| path.starts_with("link/")));
}

#[cfg(unix)]
#[test]
fn a_walk_counts_directories_it_cannot_read() {
    use std::os::unix::fs::PermissionsExt;
    if !pplx_space_test_env::unprivileged_or_skip("be refused a directory") {
        return;
    }
    let root = tree();
    let locked = root.path().join("src/deep");
    std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o0)).unwrap();
    let (_, summary) = walk(root.path(), WalkRequest::default());
    std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o700)).unwrap();
    assert_eq!((summary.unreadable, summary.truncated), (1, false));
}

#[cfg(unix)]
#[test]
fn containment_follows_symlinks() {
    let root = tree();
    let outside = tree();
    std::os::unix::fs::symlink(outside.path(), root.path().join("escape")).unwrap();
    std::os::unix::fs::symlink("src", root.path().join("inside")).unwrap();
    for (path, contained) in [
        ("", true),
        ("inside/b.rs", true),
        ("src/../a.rs", true),
        ("escape/a.rs", false),
    ] {
        let resolved = canonicalize(&root.path().join(path), Some(root.path())).unwrap();
        assert_eq!(resolved.contained, Some(contained), "{path}");
        assert_eq!(
            resolved.path,
            std::fs::canonicalize(&resolved.path).unwrap()
        );
    }
    // A sibling sharing the prefix is not inside.
    let sibling = format!("{}-sibling", root.path().join("src").display());
    std::fs::create_dir(&sibling).unwrap();
    let resolved = canonicalize(Path::new(&sibling), Some(&root.path().join("src"))).unwrap();
    assert_eq!(resolved.contained, Some(false));
    assert!(canonicalize(&root.path().join("missing"), None).is_err());
}
