use super::*;
use std::ffi::OsString;
use std::os::unix::fs::MetadataExt as _;

const PREFIX: &str = ".test-";

fn names(directory: &Path) -> Vec<OsString> {
    let mut names: Vec<_> = std::fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    names.sort();
    names
}

#[test]
fn a_failed_writer_keeps_the_destination_and_leaves_no_temporary_file() {
    let temp = tempfile::tempdir().unwrap();
    std::fs::write(temp.path().join("destination"), "old").unwrap();
    let parent = File::open(temp.path()).unwrap();

    let failed = write_at(
        &parent,
        "destination".as_ref(),
        PREFIX,
        Durability::Durable,
        |mut output| {
            use std::io::Write as _;
            output.write_all(b"partial").unwrap();
            Err("injected")
        },
    );

    assert!(
        matches!(failed, Err(AtomicWriteError::Write("injected"))),
        "{failed:?}"
    );
    assert_eq!(
        std::fs::read(temp.path().join("destination")).unwrap(),
        b"old"
    );
    assert_eq!(names(temp.path()), ["destination"]);
}

#[test]
fn a_refused_prefix_or_name_creates_nothing() {
    let temp = tempfile::tempdir().unwrap();
    // Without the refusal, a name through this directory could be renamed into.
    std::fs::create_dir(temp.path().join("nested")).unwrap();
    let parent = File::open(temp.path()).unwrap();
    let attempt = |name: &str, prefix: &str| {
        let mut called = false;
        let result = write_at(&parent, name.as_ref(), prefix, Durability::Durable, |_| {
            called = true;
            Ok::<_, ()>(())
        });
        assert!(!called, "the writer ran for {name:?} with {prefix:?}");
        result.map(drop)
    };

    for prefix in ["nested/", "nul\0"] {
        let refused = attempt("destination", prefix);
        assert!(
            matches!(refused, Err(AtomicWriteError::InvalidTemporaryName)),
            "{prefix:?}: {refused:?}"
        );
    }
    for name in [
        "",
        ".",
        "..",
        "nested/destination",
        "destination/",
        "/destination",
        "./destination",
        "desti\0nation",
    ] {
        let refused = attempt(name, PREFIX);
        assert!(
            matches!(refused, Err(AtomicWriteError::InvalidName)),
            "{name:?}: {refused:?}"
        );
        for (from, to) in [(name, "nested"), ("nested", name)] {
            let refused = exchange(&parent, from.as_ref(), to.as_ref()).unwrap_err();
            assert_eq!(
                refused.kind(),
                io::ErrorKind::InvalidInput,
                "{from:?} and {to:?}"
            );
        }
    }
    assert_eq!(names(temp.path()), ["nested"]);
    assert!(names(&temp.path().join("nested")).is_empty());
}

#[test]
fn a_durable_write_replaces_the_file_and_returns_its_new_inode() {
    let temp = tempfile::tempdir().unwrap();
    let destination = temp.path().join("destination");
    std::fs::write(&destination, "old").unwrap();
    let old = File::open(&destination).unwrap();
    let parent = File::open(temp.path()).unwrap();

    let output = write_at(
        &parent,
        "destination".as_ref(),
        PREFIX,
        Durability::Durable,
        |mut output| {
            use std::io::Write as _;
            output.write_all(b"new").map_err(drop)
        },
    )
    .unwrap();

    assert_eq!(std::fs::read(&destination).unwrap(), b"new");
    let (returned, named, replaced) = (
        output.metadata().unwrap(),
        std::fs::metadata(&destination).unwrap(),
        old.metadata().unwrap(),
    );
    assert_eq!((returned.dev(), returned.ino()), (named.dev(), named.ino()));
    assert_ne!(returned.ino(), replaced.ino());
    let mut kept = String::new();
    io::Read::read_to_string(&mut &old, &mut kept).unwrap();
    assert_eq!(kept, "old");
}

fn write_new(
    parent: &File,
    options: WriteOptions<'_>,
) -> Result<File, AtomicWriteError<io::Error>> {
    write_at_with(
        parent,
        "destination".as_ref(),
        options,
        Durability::Durable,
        |mut output| io::Write::write_all(&mut output, b"new"),
    )
}

#[test]
fn the_temporary_file_takes_the_chosen_mode_less_the_umask() {
    use std::os::unix::fs::PermissionsExt as _;
    let temp = tempfile::tempdir().unwrap();
    let parent = File::open(temp.path()).unwrap();

    // The umask is per process, and nextest runs each test in its own.
    let previous = nix::sys::stat::umask(Mode::from_bits_truncate(0o027));
    let output = write_new(&parent, WriteOptions::unique(PREFIX, ".tmp").mode(0o664));
    nix::sys::stat::umask(previous);
    let output = output.unwrap();

    assert_eq!(
        output.metadata().unwrap().permissions().mode() & 0o7777,
        0o640
    );
    let named = std::fs::metadata(temp.path().join("destination")).unwrap();
    assert_eq!(named.permissions().mode() & 0o7777, 0o640);
}

#[test]
fn a_unique_temporary_name_takes_the_prefix_and_suffix() {
    let temp = tempfile::tempdir().unwrap();
    let parent = File::open(temp.path()).unwrap();
    let mut seen = None;

    write_at_with(
        &parent,
        "destination".as_ref(),
        WriteOptions::unique(PREFIX, ".staged"),
        Durability::Ephemeral,
        |_| {
            seen = Some(names(temp.path()));
            Ok::<_, ()>(())
        },
    )
    .unwrap();

    let [staged] = seen.unwrap().try_into().unwrap();
    let staged = staged.into_string().unwrap();
    let uuid = staged
        .strip_prefix(PREFIX)
        .and_then(|rest| rest.strip_suffix(".staged"))
        .unwrap();
    assert_eq!(uuid::Uuid::parse_str(uuid).unwrap().get_version_num(), 7);
    assert_eq!(names(temp.path()), ["destination"]);
}

#[test]
fn a_fixed_temporary_name_replaces_a_leftover_from_an_interrupted_write() {
    let temp = tempfile::tempdir().unwrap();
    std::fs::write(temp.path().join(".destination.next"), "stale partial").unwrap();
    let parent = File::open(temp.path()).unwrap();

    write_new(&parent, WriteOptions::fixed(".destination.next".as_ref())).unwrap();

    assert_eq!(
        std::fs::read(temp.path().join("destination")).unwrap(),
        b"new"
    );
    assert_eq!(names(temp.path()), ["destination"]);
}

#[test]
fn a_symlink_left_at_a_fixed_temporary_name_is_unlinked_not_followed() {
    let temp = tempfile::tempdir().unwrap();
    let target = temp.path().join("target");
    std::fs::write(&target, "kept").unwrap();
    std::os::unix::fs::symlink(&target, temp.path().join(".destination.next")).unwrap();
    let parent = File::open(temp.path()).unwrap();

    write_new(&parent, WriteOptions::fixed(".destination.next".as_ref())).unwrap();

    assert_eq!(std::fs::read(&target).unwrap(), b"kept");
    let named = std::fs::symlink_metadata(temp.path().join("destination")).unwrap();
    assert!(named.is_file());
    assert_eq!(
        std::fs::read(temp.path().join("destination")).unwrap(),
        b"new"
    );
    assert_eq!(names(temp.path()), ["destination", "target"]);
}

#[test]
fn a_fixed_temporary_name_equal_to_the_destination_is_refused() {
    let temp = tempfile::tempdir().unwrap();
    std::fs::write(temp.path().join("destination"), "old").unwrap();
    let parent = File::open(temp.path()).unwrap();

    for fixed in ["destination", "", "..", "nested/next", "ne\0xt"] {
        let refused = write_new(&parent, WriteOptions::fixed(fixed.as_ref()));
        assert!(
            matches!(refused, Err(AtomicWriteError::InvalidTemporaryName)),
            "{fixed:?}: {refused:?}"
        );
    }
    for suffix in ["/next", "nul\0"] {
        let refused = write_new(&parent, WriteOptions::unique(PREFIX, suffix));
        assert!(
            matches!(refused, Err(AtomicWriteError::InvalidTemporaryName)),
            "{suffix:?}: {refused:?}"
        );
    }

    assert_eq!(
        std::fs::read(temp.path().join("destination")).unwrap(),
        b"old"
    );
    assert_eq!(names(temp.path()), ["destination"]);
}

#[test]
fn a_directory_at_a_fixed_temporary_name_fails_the_write_and_stays() {
    let temp = tempfile::tempdir().unwrap();
    std::fs::write(temp.path().join("destination"), "old").unwrap();
    std::fs::create_dir(temp.path().join(".destination.next")).unwrap();
    let parent = File::open(temp.path()).unwrap();
    let mut called = false;

    let failed = write_at_with(
        &parent,
        "destination".as_ref(),
        WriteOptions::fixed(".destination.next".as_ref()),
        Durability::Durable,
        |_| {
            called = true;
            Ok::<_, ()>(())
        },
    );

    // `EEXIST` would be the exclusive create's answer for a name that is
    // taken; the unlink refuses the directory first.
    assert!(
        matches!(
            failed,
            Err(AtomicWriteError::CreateTemporary(errno))
                if errno != nix::errno::Errno::EEXIST
        ),
        "{failed:?}"
    );
    assert!(!called, "the writer ran");
    assert_eq!(
        std::fs::read(temp.path().join("destination")).unwrap(),
        b"old"
    );
    assert!(temp.path().join(".destination.next").is_dir());
    assert_eq!(names(temp.path()), [".destination.next", "destination"]);
}
