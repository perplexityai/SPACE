use super::*;
use std::os::unix::fs::{FileExt, symlink};

#[cfg(target_os = "linux")]
#[test]
fn staging_preserves_nocow_sparse_files_and_clone_isolation() {
    use rustix::fs::{IFlags, fstatfs, ioctl_getflags, ioctl_setflags};

    let Some(root) = std::env::var_os("SPACE_NOCOW_TEST_BTRFS_DIR") else {
        assert!(
            std::env::var_os("CI").is_none()
                && std::env::var_os("SPACE_CI_REQUIRE_TEST_DEPS").is_none(),
            "CI must provide the disposable NoCoW btrfs fixture"
        );
        eprintln!("not opted in: set SPACE_NOCOW_TEST_BTRFS_DIR to a disposable btrfs directory");
        return;
    };
    let tmp = tempfile::tempdir_in(root).unwrap();
    let directory = File::open(tmp.path()).unwrap();
    assert_eq!(fstatfs(&directory).unwrap().f_type, libc::BTRFS_SUPER_MAGIC);
    let source_path = tmp.path().join("source");
    let source = File::options()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&source_path)
        .unwrap();
    ioctl_setflags(&source, ioctl_getflags(&source).unwrap() | IFlags::NOCOW).unwrap();
    source.set_len(16 * 1024 * 1024).unwrap();
    source.write_all_at(b"original", 1024 * 1024).unwrap();
    source.sync_all().unwrap();

    for (name, policy) in [
        ("default", IFlags::empty()),
        ("nocow", IFlags::NOCOW),
        ("compressed", IFlags::COMPRESSED),
        ("uncompressed", IFlags::from_bits_retain(0x0000_0400)),
    ] {
        let path = tmp.path().join(name);
        std::fs::create_dir(&path).unwrap();
        let destination = File::open(&path).unwrap();
        ioctl_setflags(&destination, policy).unwrap();
        let copied = stage_open_file(&source, &destination, "copy".as_ref()).unwrap();
        assert!(ioctl_getflags(&copied).unwrap().contains(IFlags::NOCOW));
        assert_eq!(
            copied.metadata().unwrap().len(),
            source.metadata().unwrap().len()
        );
        assert!(copied.metadata().unwrap().blocks() * 512 < 1024 * 1024);
        copied.write_all_at(b"modified", 1024 * 1024).unwrap();
        copied.sync_all().unwrap();
        let mut bytes = [0; 8];
        source.read_exact_at(&mut bytes, 1024 * 1024).unwrap();
        assert_eq!(&bytes, b"original");
        File::open(path.join("copy"))
            .unwrap()
            .read_exact_at(&mut bytes, 1024 * 1024)
            .unwrap();
        assert_eq!(&bytes, b"modified");
    }
}

#[test]
fn descriptor_staging_keeps_pins_and_preserves_output_on_failure() {
    let (_tmp, root) = setup();
    let src_path = root.join("staging/state");
    let dst_path = root.join("work/state");
    std::fs::write(&src_path, b"staged").unwrap();
    std::fs::write(&dst_path, b"previous").unwrap();
    let source = File::open(&src_path).unwrap();
    let destination = File::open(root.join("work")).unwrap();
    // A real failed read occurs after creation/truncation of the staging file.
    let unreadable = File::options().write(true).open(&src_path).unwrap();
    stage_open_file(&unreadable, &destination, "state".as_ref()).unwrap_err();
    assert_eq!(std::fs::read(&dst_path).unwrap(), b"previous");
    assert_eq!(std::fs::read_dir(root.join("work")).unwrap().count(), 1);

    let outside = root.join("outside");
    std::fs::create_dir(&outside).unwrap();
    std::fs::write(outside.join("state"), b"private").unwrap();
    std::fs::rename(&src_path, root.join("staging/original")).unwrap();
    symlink(outside.join("state"), &src_path).unwrap();
    std::fs::rename(root.join("work"), root.join("pinned-work")).unwrap();
    symlink(&outside, root.join("work")).unwrap();
    let copied = stage_open_file(&source, &destination, "state".as_ref()).unwrap();
    assert_eq!(
        std::fs::read(root.join("pinned-work/state")).unwrap(),
        b"staged"
    );
    assert_eq!(std::fs::read(outside.join("state")).unwrap(), b"private");
    std::fs::remove_file(root.join("staging/original")).unwrap();
    assert_eq!(source.metadata().unwrap().nlink(), 0);
    stage_open_file(&source, &destination, "unlinked".as_ref()).unwrap();
    assert_eq!(
        std::fs::read(root.join("pinned-work/unlinked")).unwrap(),
        b"staged"
    );
    assert_eq!(
        copied.metadata().unwrap().ino(),
        std::fs::metadata(root.join("pinned-work/state"))
            .unwrap()
            .ino()
    );

    // Destination replacement after publication must not redirect the returned
    // descriptor used for privileged ownership changes.
    std::fs::rename(
        root.join("pinned-work/state"),
        root.join("pinned-work/copied"),
    )
    .unwrap();
    symlink(outside.join("state"), root.join("pinned-work/state")).unwrap();
    assert_eq!(
        copied.metadata().unwrap().ino(),
        std::fs::metadata(root.join("pinned-work/copied"))
            .unwrap()
            .ino()
    );
}

fn setup() -> (tempfile::TempDir, PathBuf) {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("root");
    std::fs::create_dir_all(root.join("work")).unwrap();
    std::fs::create_dir_all(root.join("staging")).unwrap();
    (tmp, root)
}

fn assert_escape(result: Result<File, ContainedCopyError>, what: &str) {
    match result {
        Err(ContainedCopyError::Escape { .. }) => {}
        other => panic!("{what} must be rejected as containment escape, got {other:?}"),
    }
}

#[test]
fn copies_content_and_overwrites_existing_destination() {
    let (_tmp, root) = setup();
    let src = root.join("staging").join("artifact.luks");
    let dst = root.join("work").join("artifact.luks");
    std::fs::write(&src, b"sealed-bytes").unwrap();
    std::fs::write(&dst, b"stale-and-longer-content").unwrap();

    stage_file_contained(&root, &src, &dst).unwrap();
    assert_eq!(std::fs::read(&dst).unwrap(), b"sealed-bytes");
}

#[test]
fn preserves_length_of_sparse_source() {
    let (_tmp, root) = setup();
    let src = root.join("work").join("sparse.luks");
    let dst = root.join("staging").join("sparse.luks");
    // 1 MiB leading hole, then a data tail.
    let file = std::fs::File::create(&src).unwrap();
    file.set_len(1024 * 1024).unwrap();
    file.write_all_at(b"tail-data", 1024 * 1024).unwrap();
    drop(file);

    stage_file_contained(&root, &src, &dst).unwrap();
    let out = std::fs::read(&dst).unwrap();
    assert_eq!(out.len(), 1024 * 1024 + 9);
    assert!(out[..1024 * 1024].iter().all(|b| *b == 0));
    assert_eq!(&out[1024 * 1024..], b"tail-data");
}

#[test]
fn src_equal_dst_preserves_content_instead_of_truncating() {
    // The caller controls both validated paths, so a same-file copy must not
    // truncate the (root-only) source before reading it.
    let (_tmp, root) = setup();
    let path = root.join("work").join("artifact.luks");
    std::fs::write(&path, b"sealed-artifact-bytes").unwrap();

    stage_file_contained(&root, &path, &path).unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), b"sealed-artifact-bytes");
}

#[test]
fn failed_copy_leaves_no_partial_at_destination() {
    // A destination that already holds a good backing must be untouched if
    // staging fails (here: source is a directory, so the open fails after
    // the temp is created) — no partial/truncated canonical file survives.
    let (_tmp, root) = setup();
    let dst = root.join("work").join("artifact.luks");
    std::fs::write(&dst, b"previous-good-backing").unwrap();
    std::fs::create_dir(root.join("staging").join("dir.luks")).unwrap();

    let result = stage_file_contained(&root, &root.join("staging").join("dir.luks"), &dst);
    assert!(result.is_err(), "copying a directory source must fail");
    assert_eq!(
        std::fs::read(&dst).unwrap(),
        b"previous-good-backing",
        "the prior destination backing must be preserved on failure"
    );
    // No staging temp left behind in the destination directory.
    let leftover: Vec<_> = std::fs::read_dir(root.join("work"))
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| e.file_name().to_string_lossy().starts_with(".stage-tmp."))
        .collect();
    assert!(
        leftover.is_empty(),
        "staging temp must be cleaned up on failure"
    );
}

#[test]
fn rejects_symlink_source_final_component() {
    let (tmp, root) = setup();
    let outside = tmp.path().join("outside-secret");
    std::fs::write(&outside, b"host-secret").unwrap();
    let src = root.join("staging").join("artifact.luks");
    symlink(&outside, &src).unwrap();

    assert_escape(
        stage_file_contained(&root, &src, &root.join("work").join("artifact.luks")),
        "symlinked source file",
    );
}

#[test]
fn rejects_symlinked_intermediate_directory_in_source() {
    // Models the caller renaming a copier-derived directory (`work/`)
    // into a symlink pointing outside the root.
    let (tmp, root) = setup();
    let outside = tmp.path().join("outside-dir");
    std::fs::create_dir_all(&outside).unwrap();
    std::fs::write(outside.join("cow.luks"), b"host-file").unwrap();
    std::fs::remove_dir(root.join("work")).unwrap();
    symlink(&outside, root.join("work")).unwrap();

    assert_escape(
        stage_file_contained(
            &root,
            &root.join("work").join("cow.luks"),
            &root.join("staging").join("cow.luks"),
        ),
        "symlinked intermediate source directory",
    );
}

#[test]
fn rejects_symlinked_stage_dir_destination() {
    // A symlinked staging *directory* must not let the copy land outside
    // the root (arbitrary host write as root).
    let (tmp, root) = setup();
    let outside = tmp.path().join("outside-stage");
    std::fs::create_dir_all(&outside).unwrap();
    let src = root.join("work").join("artifact.luks");
    std::fs::write(&src, b"sealed-bytes").unwrap();
    std::fs::remove_dir(root.join("staging")).unwrap();
    symlink(&outside, root.join("staging")).unwrap();

    assert_escape(
        stage_file_contained(&root, &src, &root.join("staging").join("artifact.luks")),
        "symlinked destination staging dir",
    );
    assert!(
        !outside.join("artifact.luks").exists(),
        "no bytes may land outside the root"
    );
}

#[test]
fn fifo_at_destination_name_is_replaced_without_blocking() {
    // A FIFO planted at the destination *name* (parent dir is legit) must
    // not wedge root's write: we never open that name, we rename over it.
    let (_tmp, root) = setup();
    let src = root.join("work").join("artifact.luks");
    std::fs::write(&src, b"sealed-bytes").unwrap();
    let dst = root.join("staging").join("artifact.luks");
    nix::unistd::mkfifo(&dst, Mode::from_bits_truncate(0o644)).unwrap();

    stage_file_contained(&root, &src, &dst).unwrap();
    let meta = std::fs::symlink_metadata(&dst).unwrap();
    assert!(
        meta.file_type().is_file(),
        "FIFO must be replaced by a regular file"
    );
    assert_eq!(std::fs::read(&dst).unwrap(), b"sealed-bytes");
}

#[test]
fn rejects_hard_linked_source() {
    // A hard link the caller planted inside the root can alias an inode
    // whose other name is outside; refuse any multiply-linked source.
    let (tmp, root) = setup();
    let outside = tmp.path().join("host-target");
    std::fs::write(&outside, b"host-secret").unwrap();
    let src = root.join("work").join("artifact.luks");
    std::fs::hard_link(&outside, &src).unwrap();

    assert_escape(
        stage_file_contained(&root, &src, &root.join("staging").join("out.luks")),
        "hard-linked source",
    );
}

#[test]
fn rejects_paths_not_beneath_the_root() {
    let (tmp, root) = setup();
    let src = root.join("work").join("artifact.luks");
    std::fs::write(&src, b"sealed-bytes").unwrap();

    assert_escape(
        stage_file_contained(&root, &src, &tmp.path().join("outside.luks")),
        "destination outside the root",
    );
    assert_escape(
        stage_file_contained(&root, &tmp.path().join("outside.luks"), &src),
        "source outside the root",
    );
    assert_escape(
        stage_file_contained(&root, &root, &src),
        "the root itself as source",
    );
    assert_escape(
        stage_file_contained(&root, &root.join("work").join("..").join("secret"), &src),
        "parent-dir traversal",
    );
}

#[test]
fn rejects_non_regular_source_without_blocking() {
    let (_tmp, root) = setup();
    let fifo = root.join("work").join("pipe.luks");
    nix::unistd::mkfifo(&fifo, Mode::from_bits_truncate(0o644)).unwrap();

    assert_escape(
        stage_file_contained(&root, &fifo, &root.join("staging").join("out.luks")),
        "FIFO source",
    );
}

/// A disk file is never empty. An empty source is refused before anything
/// replaces the destination, so the destination's bytes survive the refusal
/// and its retry; a non-empty source is copied over them as before, and the
/// general copy still copies an empty file.
#[test]
fn a_disk_file_copy_refuses_an_empty_source_and_keeps_the_destination() {
    let (_tmp, root) = setup();
    let src = root.join("staging").join("cow.luks");
    let dst = root.join("work").join("cow.luks");
    std::fs::write(&src, b"").unwrap();
    std::fs::write(&dst, b"retained writes").unwrap();

    for attempt in ["first attempt", "retry"] {
        assert_escape(stage_disk_file_contained(&root, &src, &dst), attempt);
        assert_eq!(
            std::fs::read(&dst).unwrap(),
            b"retained writes",
            "{attempt}"
        );
    }

    std::fs::write(&src, b"sealed replacement writes").unwrap();
    stage_disk_file_contained(&root, &src, &dst).unwrap();
    assert_eq!(std::fs::read(&dst).unwrap(), b"sealed replacement writes");

    let empty = root.join("staging").join("empty");
    std::fs::write(&empty, b"").unwrap();
    let out = root.join("work").join("out");
    stage_file_contained(&root, &empty, &out).unwrap();
    assert_eq!(std::fs::read(&out).unwrap(), b"");
}

/// `root/work/deep/disk` is the file inside; `outside` has a `disk` and a
/// `deep/disk` that no open beneath `root` may reach.
fn open_fixture() -> (tempfile::TempDir, PathBuf, PathBuf) {
    let (tmp, root) = setup();
    let outside = tmp.path().join("outside");
    for dir in [root.join("work/deep"), outside.join("deep")] {
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("disk"), b"data").unwrap();
    }
    std::fs::write(outside.join("disk"), b"data").unwrap();
    (tmp, root, outside)
}

fn inode(file: &File) -> (u64, u64) {
    let meta = file.metadata().unwrap();
    (meta.dev(), meta.ino())
}

fn inode_at(path: &Path) -> (u64, u64) {
    let meta = std::fs::symlink_metadata(path).unwrap();
    (meta.dev(), meta.ino())
}

#[test]
fn open_returns_the_named_inode_read_only_and_close_on_exec() {
    use nix::fcntl::{FcntlArg, FdFlag, fcntl};
    let (_tmp, root, _outside) = open_fixture();
    let path = root.join("work/deep/disk");

    let file = open_contained(&root, &path).unwrap();
    assert_eq!(inode(&file), inode_at(&path));
    file.write_at(b"x", 0).unwrap_err();
    let flags = FdFlag::from_bits_retain(fcntl(&file, FcntlArg::F_GETFD).unwrap());
    assert!(flags.contains(FdFlag::FD_CLOEXEC));
}

/// `.` components and repeated or trailing slashes are dropped before the
/// walk, as `Path::components` does; they name the same file.
#[test]
fn open_drops_dot_components_and_extra_slashes() {
    let (_tmp, root, _outside) = open_fixture();
    let mut spelled = root.clone().into_os_string();
    spelled.push("/./work//deep/./disk/");

    let file = open_contained(&root, Path::new(&spelled)).unwrap();
    assert_eq!(inode(&file), inode_at(&root.join("work/deep/disk")));
}

#[test]
fn open_rejects_a_symlinked_parent_at_depth_one() {
    let (_tmp, root, outside) = open_fixture();
    std::fs::remove_dir_all(root.join("work")).unwrap();
    symlink(&outside, root.join("work")).unwrap();

    assert_escape(
        open_contained(&root, &root.join("work/deep/disk")),
        "symlinked first directory",
    );
}

#[test]
fn open_rejects_a_symlinked_parent_at_a_deeper_level() {
    let (_tmp, root, outside) = open_fixture();
    std::fs::remove_dir_all(root.join("work/deep")).unwrap();
    symlink(outside.join("deep"), root.join("work/deep")).unwrap();

    assert_escape(
        open_contained(&root, &root.join("work/deep/disk")),
        "symlinked second directory",
    );
}

/// Links above the root are followed; the root's own name is not.
#[test]
fn open_fails_on_a_root_that_is_a_symlink_but_follows_links_above_it() {
    let (tmp, root, _outside) = open_fixture();
    let link = tmp.path().join("link");
    symlink(tmp.path(), &link).unwrap();
    let above = link.join("root");
    let file = open_contained(&above, &above.join("work/deep/disk")).unwrap();
    assert_eq!(inode(&file), inode_at(&root.join("work/deep/disk")));

    std::fs::remove_file(&link).unwrap();
    symlink(&root, &link).unwrap();
    match open_contained(&link, &link.join("work/deep/disk")) {
        Err(ContainedCopyError::Io {
            op: "open", source, ..
        }) => {
            // Linux 6.12 answers ENOTDIR to O_DIRECTORY | O_NOFOLLOW on a symlink.
            let refused = matches!(source.raw_os_error(), Some(libc::ENOTDIR | libc::ELOOP));
            assert!(refused || !cfg!(target_os = "linux"), "{source}");
        }
        other => panic!("a symlinked root must fail the open of the root, got {other:?}"),
    }
}

/// `root` with `tail` added to its text.
fn spelled(root: &Path, tail: &str) -> PathBuf {
    let mut text = root.as_os_str().to_os_string();
    text.push(tail);
    PathBuf::from(text)
}

/// After a trailing separator or `.` the OS follows a link at the name before
/// it, whatever the open flags ask. The root is opened without them, so the
/// open and the copy fail at the root as they do for the bare name.
#[test]
fn a_symlinked_root_fails_the_open_however_it_is_spelled() {
    let (tmp, root, _outside) = open_fixture();
    let link = tmp.path().join("link");
    symlink(&root, &link).unwrap();

    let mut wrong = Vec::new();
    for tail in ["/", "/.", "//"] {
        let link = spelled(&link, tail);
        let path = link.join("work/deep/disk");
        let copy = link.join("work/copy");
        for (call, result) in [
            ("open", open_contained(&link, &path)),
            ("copy", stage_file_contained(&link, &path, &copy)),
            ("disk copy", stage_disk_file_contained(&link, &path, &copy)),
        ] {
            match result {
                Err(ContainedCopyError::Io {
                    op: "open",
                    path: at,
                    source,
                }) if at == link
                    && (matches!(source.raw_os_error(), Some(libc::ENOTDIR | libc::ELOOP))
                        || !cfg!(target_os = "linux")) => {}
                other => wrong.push(format!("{call}, root ending in {tail:?}: {other:?}")),
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "a symlinked root must fail the open of the root:\n{}",
        wrong.join("\n")
    );
    assert!(!root.join("work/copy").exists());
}

#[test]
fn a_root_that_is_a_directory_opens_however_it_is_spelled() {
    let (_tmp, root, _outside) = open_fixture();
    let inside = inode_at(&root.join("work/deep/disk"));

    for tail in ["/", "/.", "//"] {
        let root = spelled(&root, tail);
        let file = open_contained(&root, &root.join("work/deep/disk")).unwrap();
        assert_eq!(inode(&file), inside, "{tail}");
    }
}

#[test]
fn the_filesystem_root_is_a_root() {
    let (_tmp, root, _outside) = open_fixture();
    // The walk starts at `/`, so no name on the way down may be a link.
    let path = root.canonicalize().unwrap().join("work/deep/disk");

    for slash in ["/", "//", "/."] {
        let file = open_contained(Path::new(slash), &path).unwrap();
        assert_eq!(inode(&file), inode_at(&path), "{slash}");
    }
}

/// A `..` in the root is left to the OS, as a link above the root is: after a
/// link it names the parent of the link's target. The path must spell it too.
#[test]
fn a_parent_dir_in_the_root_is_resolved_by_the_os() {
    let (tmp, root, _outside) = open_fixture();
    let inside = inode_at(&root.join("work/deep/disk"));
    let link = tmp.path().join("link");
    symlink(root.join("work"), &link).unwrap();

    for root in [root.join("work/.."), link.join("..")] {
        let file = open_contained(&root, &root.join("work/deep/disk")).unwrap();
        assert_eq!(inode(&file), inside, "{}", root.display());
    }
    assert_escape(
        open_contained(&root.join("work/.."), &root.join("work/deep/disk")),
        "path that does not spell the root's `..`",
    );
}

#[test]
fn open_rejects_a_symlink_as_the_last_component() {
    let (_tmp, root, outside) = open_fixture();
    symlink(outside.join("disk"), root.join("work/link")).unwrap();

    assert_escape(
        open_contained(&root, &root.join("work/link")),
        "symlinked last component",
    );
}

#[test]
fn open_rejects_a_parent_dir_component() {
    let (_tmp, root, _outside) = open_fixture();

    assert_escape(
        open_contained(&root, &root.join("work/../../outside/disk")),
        "`..` that reaches a file outside the root",
    );
}

#[test]
fn open_rejects_a_path_outside_the_root() {
    let (_tmp, root, outside) = open_fixture();

    assert_escape(
        open_contained(&root, &outside.join("disk")),
        "absolute path elsewhere",
    );
    // `outside` shares the root's parent; `root` is a prefix of neither name.
    assert_escape(
        open_contained(&root.join("wor"), &root.join("work/deep/disk")),
        "root that is a name prefix, not a parent",
    );
    assert_escape(open_contained(&root, &root), "the root itself");
}

#[test]
fn open_rejects_a_relative_path() {
    let (_tmp, root, _outside) = open_fixture();

    assert_escape(
        open_contained(&root, Path::new("work/deep/disk")),
        "relative path",
    );
}

/// `path` as the working directory names it: up to `/`, then down.
fn relative(path: &Path) -> PathBuf {
    let cwd = std::env::current_dir().unwrap();
    let up = cwd
        .components()
        .filter(|part| matches!(part, Component::Normal(_)));
    let up: PathBuf = up.map(|_| "..").collect();
    up.join(path.strip_prefix("/").unwrap())
}

/// A relative root and a relative path that starts with it pass the prefix
/// check, and the OS would open them from the working directory.
#[test]
fn open_rejects_a_root_or_a_path_that_is_not_absolute() {
    let (_tmp, root, _outside) = open_fixture();
    let path = root.join("work/deep/disk");
    let (relative_root, relative_path) = (relative(&root), relative(&path));
    assert_eq!(inode_at(&relative_path), inode_at(&path));

    let mut wrong = Vec::new();
    for (what, root, path) in [
        (
            "a relative pair that matches",
            &relative_root,
            &relative_path,
        ),
        ("a relative root", &relative_root, &path),
        ("a relative path", &root, &relative_path),
    ] {
        match open_contained(root, path) {
            Err(ContainedCopyError::Escape { detail, .. }) if detail.contains("absolute") => {}
            other => wrong.push(format!("{what}: {other:?}")),
        }
    }
    assert!(
        wrong.is_empty(),
        "must be refused as not absolute:\n{}",
        wrong.join("\n")
    );
}

/// The callers of the copy pass absolute names. What the copy does with a
/// relative pair that matches is pinned here: changing it is its own decision.
#[test]
fn a_copy_takes_a_relative_root_and_path_that_match() {
    let (_tmp, root) = setup();
    std::fs::write(root.join("staging/cow.luks"), b"sealed-bytes").unwrap();
    let root_from_here = relative(&root);
    let src = root_from_here.join("staging/cow.luks");

    stage_file_contained(&root_from_here, &src, &root_from_here.join("work/file")).unwrap();
    stage_disk_file_contained(&root_from_here, &src, &root_from_here.join("work/disk")).unwrap();
    for copy in ["work/file", "work/disk"] {
        assert_eq!(std::fs::read(root.join(copy)).unwrap(), b"sealed-bytes");
    }
}

#[test]
fn open_reports_a_missing_file_or_directory_as_not_found() {
    let (_tmp, root, _outside) = open_fixture();

    for path in ["work/deep/absent", "absent/disk"] {
        match open_contained(&root, &root.join(path)) {
            Err(ContainedCopyError::Io { source, .. }) => {
                assert_eq!(source.kind(), io::ErrorKind::NotFound, "{path}");
            }
            other => panic!("{path} must be an I/O error, got {other:?}"),
        }
    }
}

#[test]
fn link_check_accepts_one_or_no_link_and_rejects_a_second() {
    let (_tmp, root, _outside) = open_fixture();
    let path = root.join("work/deep/disk");
    let alias = root.join("work/alias");
    let file = open_contained(&root, &path).unwrap();
    let check = || require_single_link_regular_file(&root, &path, &file);

    assert_eq!(check().unwrap().len(), 4);
    std::fs::hard_link(&path, &alias).unwrap();
    assert!(matches!(check(), Err(ContainedCopyError::Escape { .. })));
    std::fs::remove_file(&alias).unwrap();
    check().unwrap();
    std::fs::remove_file(&path).unwrap();
    assert_eq!(check().unwrap().nlink(), 0);
}

#[test]
fn link_check_reads_the_descriptor_not_the_path() {
    let (_tmp, root, _outside) = open_fixture();
    let (one, two) = (root.join("work/deep/disk"), root.join("work/two"));
    std::fs::write(&two, b"data").unwrap();
    std::fs::hard_link(&two, root.join("work/alias")).unwrap();
    let one_link = open_contained(&root, &one).unwrap();
    let two_links = open_contained(&root, &two).unwrap();

    require_single_link_regular_file(&root, &two, &one_link).unwrap();
    assert_escape(
        require_single_link_regular_file(&root, &one, &two_links).map(|_| two_links),
        "descriptor with two links, labelled with a one-link path",
    );
}

#[test]
fn open_does_not_block_on_a_fifo_and_the_type_check_rejects_it() {
    let (_tmp, root, _outside) = open_fixture();
    let fifo = root.join("work/pipe");
    nix::unistd::mkfifo(&fifo, Mode::from_bits_truncate(0o644)).unwrap();

    let (sender, receiver) = std::sync::mpsc::channel();
    let (thread_root, thread_fifo) = (root.clone(), fifo.clone());
    std::thread::spawn(move || sender.send(open_contained(&thread_root, &thread_fifo)));
    let file = receiver
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("the open must return while the FIFO has no writer")
        .unwrap();
    assert_escape(
        require_single_link_regular_file(&root, &fifo, &file).map(|_| file),
        "FIFO",
    );
}

#[test]
fn open_does_not_follow_a_directory_replaced_by_a_symlink_between_opens() {
    let (_tmp, root, outside) = open_fixture();
    let path = root.join("work/deep/disk");
    let inside = inode_at(&path);
    assert_eq!(inode(&open_contained(&root, &path).unwrap()), inside);

    std::fs::rename(root.join("work"), root.join("work.moved")).unwrap();
    symlink(&outside, root.join("work")).unwrap();
    assert_escape(open_contained(&root, &path), "replaced directory");

    std::fs::remove_file(root.join("work")).unwrap();
    std::fs::rename(root.join("work.moved"), root.join("work")).unwrap();
    assert_eq!(inode(&open_contained(&root, &path).unwrap()), inside);
}

/// A check of the name followed by an open of the name would pass every test
/// above. Here another thread exchanges the directory and a symlink to the
/// outside all the time; an open may fail, but never reaches the outside file.
/// The opens go on until the other thread has made enough exchanges since the
/// first open and the result of an open, a file or a refusal, has differed
/// from the result of the open before it often enough; a run that does not
/// get there within the time limit fails: it reports an open that reached the
/// outside file first, else the counts.
#[cfg(target_os = "linux")]
#[test]
fn open_never_follows_a_directory_exchanged_with_a_symlink_during_the_walk() {
    use rustix::fs::{CWD, RenameFlags, renameat_with};
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::time::{Duration, Instant};
    const OPENS: u64 = 10_000;
    const EXCHANGES: u64 = 10_000;
    const CHANGES: u64 = 100;
    // The burst is odd, so each burst leaves the name changed. The pause is
    // there so that, with one CPU, the wake-up of the exchange thread
    // interrupts an open at any point.
    const BURST: u64 = 101;
    const PAUSE: Duration = Duration::from_micros(500);
    const LIMIT: Duration = Duration::from_secs(30);
    let (_tmp, root, outside) = open_fixture();
    let (dir, link) = (root.join("work"), root.join("work.link"));
    symlink(&outside, &link).unwrap();
    let path = root.join("work/deep/disk");
    let inside = inode_at(&path);

    let (stop, exchanges) = (AtomicBool::new(false), AtomicU64::new(0));
    let (mut returned, mut refused, mut followed) = (0_u64, 0_u64, 0_u64);
    let (mut changes, mut last) = (0_u64, None);
    let (complete, exchanged) = std::thread::scope(|scope| {
        scope.spawn(|| {
            while !stop.load(Ordering::Relaxed) {
                renameat_with(CWD, &dir, CWD, &link, RenameFlags::EXCHANGE).unwrap();
                if exchanges.fetch_add(1, Ordering::Relaxed) % BURST == BURST - 1 {
                    std::thread::sleep(PAUSE);
                }
            }
        });
        let (start, before) = (Instant::now(), exchanges.load(Ordering::Relaxed));
        let result = loop {
            let is_file = match open_contained(&root, &path) {
                Ok(file) => {
                    returned += 1;
                    followed += u64::from(inode(&file) != inside);
                    true
                }
                Err(_) => {
                    refused += 1;
                    false
                }
            };
            changes += u64::from(last.is_some_and(|earlier| earlier != is_file));
            last = Some(is_file);
            let exchanged = exchanges.load(Ordering::Relaxed) - before;
            if returned + refused >= OPENS && exchanged >= EXCHANGES && changes >= CHANGES {
                break (true, exchanged);
            }
            if start.elapsed() > LIMIT {
                break (false, exchanged);
            }
        };
        stop.store(true, Ordering::Relaxed);
        result
    });
    assert_eq!(followed, 0, "opens that reached the outside file");
    assert!(
        complete,
        "time limit reached with {exchanged} exchanges, {returned} opens that returned a file, \
         {refused} refused opens and {changes} changes of the result"
    );
}
