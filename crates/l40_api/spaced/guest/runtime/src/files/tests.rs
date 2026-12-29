use super::*;

struct Collect {
    root: PathBuf,
    paths: Vec<String>,
}

impl Visitor for Collect {
    fn describe(&self, path: &Path, metadata: &Metadata) -> Result<FileInfo, Status> {
        // Stands for an entry the protocol cannot describe.
        if path.ends_with("unnameable") {
            return Err(Status::invalid_argument("unnameable"));
        }
        let file_type = if metadata.is_symlink() {
            FileType::Symlink
        } else if metadata.is_dir() {
            FileType::Directory
        } else {
            FileType::File
        };
        Ok(FileInfo {
            file_type: file_type as i32,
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
    let cases: [(WalkRequest, &[&str]); 9] = [
        (WalkRequest::default(), &all),
        // A glob that matches everything selects every kind of entry too.
        (
            WalkRequest {
                include_globs: strings(&["**"]),
                ..Default::default()
            },
            &all,
        ),
        (
            WalkRequest {
                depth: Some(1),
                ..Default::default()
            },
            &["a.rs", "src", "vendor"],
        ),
        (
            WalkRequest {
                include_globs: strings(&["*.rs"]),
                ..Default::default()
            },
            &["a.rs"],
        ),
        (
            WalkRequest {
                include_globs: strings(&["**/*.rs"]),
                exclude_globs: strings(&["vendor"]),
                ..Default::default()
            },
            &["a.rs", "src/b.rs", "src/deep/c.rs"],
        ),
        // An exclusion drops the entry and everything below it, at any depth.
        (
            WalkRequest {
                exclude_globs: strings(&["**/src", "*.rs"]),
                ..Default::default()
            },
            &["vendor"],
        ),
        (
            WalkRequest {
                types: vec![FileType::File as i32],
                exclude_globs: strings(&["vendor"]),
                max_results: Some(3),
                ..Default::default()
            },
            &["a.rs", "src/b.rs", "src/deep/c.rs"],
        ),
        // Directories are entered whether or not they are returned.
        (
            WalkRequest {
                types: vec![FileType::Directory as i32],
                ..Default::default()
            },
            &["src", "src/deep", "vendor", "vendor/src"],
        ),
        (
            WalkRequest {
                include_globs: strings(&["A.RS"]),
                ..Default::default()
            },
            if cfg!(windows) { &["a.rs"] } else { &[] },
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
    let (paths, summary) = walk(
        root.path(),
        WalkRequest {
            include_globs: vec!["**/*.absent".into()],
            max_scanned: Some(2),
            ..Default::default()
        },
    );
    assert!(paths.is_empty());
    assert_eq!((summary.scanned, summary.truncated), (2, true));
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
    // The bound is met before the next entry is described, so one that
    // cannot be described truncates the walk and does not fail it.
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir(root.path().join("later")).unwrap();
    for file in ["first", "later/unnameable"] {
        std::fs::write(root.path().join(file), file).unwrap();
    }
    let one_file = WalkRequest {
        types: vec![FileType::File as i32],
        max_results: Some(1),
        ..Default::default()
    };
    let (paths, summary) = walk(root.path(), one_file);
    assert_eq!((paths, summary.truncated), (vec!["first".to_owned()], true));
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
            types: vec![FileType::Unspecified as i32],
            ..Default::default()
        },
        WalkRequest {
            exclude_globs: vec!["../*".into()],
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
    let mut collector = Collect {
        root: root.path().into(),
        paths: Vec::new(),
    };
    Walk::new(&WalkRequest::default())
        .unwrap()
        .run(&root.path().join("link"), &mut collector)
        .expect_err("a linked root must not be traversed");
    assert!(collector.paths.is_empty());
    let (paths, _) = walk(root.path(), WalkRequest::default());
    assert!(paths.contains(&"link".to_owned()));
    assert!(!paths.iter().any(|path| path.starts_with("link/")));
    std::os::unix::fs::symlink("a.rs", root.path().join("also.rs")).unwrap();
    let (paths, summary) = walk(
        root.path(),
        WalkRequest {
            include_globs: vec!["*.rs".into()],
            types: vec![FileType::File as i32],
            max_results: Some(1),
            ..Default::default()
        },
    );
    assert_eq!(paths, ["a.rs"]);
    assert!(!summary.truncated);
    // An entry of a kind that was not asked for is left out before it is
    // described, so one that cannot be described does not end the walk.
    std::os::unix::fs::symlink("a.rs", root.path().join("unnameable")).unwrap();
    let files = WalkRequest {
        types: vec![FileType::File as i32, FileType::File as i32],
        ..Default::default()
    };
    assert_eq!(walk(root.path(), files).0.len(), 4);
    Walk::new(&WalkRequest::default())
        .unwrap()
        .run(root.path(), &mut collector)
        .expect_err("every kind includes the link");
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
