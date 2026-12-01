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
            matches!(refused, Err(AtomicWriteError::InvalidPrefix)),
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
