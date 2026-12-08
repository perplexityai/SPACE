use super::*;

/// The entry point with a fixed page-cache operation name.
fn extract_tar_payload(
    archive: &Path,
    dst: &Path,
    source_path: Option<&str>,
) -> Result<PathBuf, TarExtractError> {
    super::extract_tar_payload(archive, dst, source_path, "extract test payload")
}

fn tar_archive(entries: &[(tar::EntryType, &str, &str)]) -> tempfile::NamedTempFile {
    let entries = entries
        .iter()
        .map(|&(kind, path, contents)| (kind, path, contents, 0o755))
        .collect::<Vec<_>>();
    tar_archive_with_modes(tar::Header::new_gnu, &entries)
}

/// An archive of `(kind, path, contents, mode)` entries, with headers made by
/// `new_header`.
fn tar_archive_with_modes(
    new_header: fn() -> tar::Header,
    entries: &[(tar::EntryType, &str, &str, u32)],
) -> tempfile::NamedTempFile {
    let archive = tempfile::NamedTempFile::new().expect("archive temp file");
    let mut builder = tar::Builder::new(archive.reopen().expect("reopen archive"));
    for &(kind, path, contents, mode) in entries {
        let mut header = new_header();
        header.set_entry_type(kind);
        header.set_mode(mode);
        // Preserve leading `./` components that append_data would normalize away.
        assert!(path.len() <= 100);
        header.as_mut_bytes()[..path.len()].copy_from_slice(path.as_bytes());
        let data = if kind.is_symlink() || kind.is_hard_link() {
            header.set_link_name(contents).expect("set link target");
            &[][..]
        } else {
            contents.as_bytes()
        };
        header.set_size(data.len() as u64);
        header.set_cksum();
        builder.append(&header, data).expect("append entry");
    }
    builder.finish().expect("finish archive");
    archive
}

fn pax_record(key: &str, value: &str) -> String {
    let record = format!(" {key}={value}\n");
    let mut length = record.len() + 1;
    loop {
        let encoded = format!("{length}{record}");
        if encoded.len() == length {
            return encoded;
        }
        length = encoded.len();
    }
}

#[test]
fn extract_tar_payload_checks_effective_extended_paths_and_links() {
    for extended in [tar::EntryType::GNULongName, tar::EntryType::XHeader] {
        for path in [
            "../outside/canary",
            "/outside/canary",
            "prefix/tree/../../canary",
        ] {
            let contents = if extended == tar::EntryType::XHeader {
                pax_record("path", path)
            } else {
                format!("{path}\0")
            };
            let archive = tar_archive(&[
                (extended, "././@LongLink", &contents),
                (tar::EntryType::Regular, "prefix/tree/safe", "overwrite"),
            ]);
            let staging = tempfile::tempdir().unwrap();

            let result = extract_tar_payload(archive.path(), staging.path(), Some("prefix/tree"));

            assert!(result.is_err(), "accepted {extended:?} path {path}");
            assert_eq!(fs::read_dir(staging.path()).unwrap().count(), 0);
        }
    }
    for extended in [tar::EntryType::GNULongLink, tar::EntryType::XHeader] {
        for target in ["../../outside", "/outside", "../../../outside"] {
            let contents = if extended == tar::EntryType::XHeader {
                pax_record("linkpath", target)
            } else {
                format!("{target}\0")
            };
            let archive = tar_archive(&[
                (extended, "././@LongLink", &contents),
                (tar::EntryType::Symlink, "prefix/tree/link", "safe"),
            ]);
            let staging = tempfile::tempdir().unwrap();

            let result = extract_tar_payload(archive.path(), staging.path(), Some("prefix/tree"));

            assert!(result.is_err(), "accepted {extended:?} target {target}");
            assert_eq!(fs::read_dir(staging.path()).unwrap().count(), 0);
        }
    }
}

#[test]
fn extract_tar_payload_accepts_extended_names_without_losing_selection() {
    let basename = "long-name".repeat(20);
    let name = format!("prefix/tree/{basename}");
    for extended in [tar::EntryType::GNULongName, tar::EntryType::XHeader] {
        let contents = if extended == tar::EntryType::XHeader {
            pax_record("path", &name)
        } else {
            format!("{name}\0")
        };
        let (link_extension, link_contents) = if extended == tar::EntryType::XHeader {
            (extended, pax_record("linkpath", &basename))
        } else {
            (tar::EntryType::GNULongLink, format!("{basename}\0"))
        };
        let archive = tar_archive(&[
            (extended, "././@LongLink", &contents),
            (tar::EntryType::Regular, "ignored", "payload"),
            (link_extension, "././@LongLink", &link_contents),
            (tar::EntryType::Symlink, "prefix/tree/link", "ignored"),
        ]);
        let staging = tempfile::tempdir().unwrap();

        let tree =
            extract_tar_payload(archive.path(), staging.path(), Some("prefix/tree")).unwrap();

        assert_eq!(
            fs::read(tree.join(Path::new(&name).file_name().unwrap())).unwrap(),
            b"payload"
        );
        assert!(!staging.path().join("ignored").exists());
        assert_eq!(
            fs::read_link(tree.join("link")).unwrap(),
            Path::new(&basename)
        );
        assert_eq!(fs::read(tree.join("link")).unwrap(), b"payload");
    }
}

#[test]
fn extract_tar_payload_never_replaces_existing_entries() {
    let kinds = [
        tar::EntryType::Regular,
        tar::EntryType::Directory,
        tar::EntryType::Symlink,
    ];
    for first in kinds {
        for second in kinds {
            for source in [None, Some("prefix/tree")] {
                let archive = tar_archive(&[
                    (first, "prefix/tree/entry", "first"),
                    (second, "prefix/tree/entry", "second"),
                ]);
                let staging = tempfile::tempdir().unwrap();

                let result = extract_tar_payload(archive.path(), staging.path(), source);

                assert_eq!(
                    result.is_ok(),
                    first.is_dir() && second.is_dir(),
                    "{first:?} then {second:?}"
                );
                let path = staging.path().join(if source.is_some() {
                    "tree/entry"
                } else {
                    "prefix/tree/entry"
                });
                if first.is_file() {
                    assert_eq!(fs::read(path).unwrap(), b"first");
                } else if first.is_symlink() {
                    assert_eq!(fs::read_link(path).unwrap(), Path::new("first"));
                } else {
                    assert!(path.symlink_metadata().unwrap().is_dir());
                }
            }
        }
    }
}

/// A mode that no default directory mode has, so a test sees whether an
/// entry's mode was applied.
const SLASH_ENTRY_MODE: u32 = 0o701;

/// The mode a directory created in staging gets.
fn staged_directory_mode() -> u32 {
    use std::os::unix::fs::PermissionsExt;

    let temp = tempfile::tempdir().unwrap();
    let directory = temp.path().join("directory");
    fs::create_dir(&directory).unwrap();
    let mode = fs::metadata(directory).unwrap().permissions().mode() & 0o7777;
    assert!(mode != SLASH_ENTRY_MODE, "staged directory mode {mode:#o}");
    mode
}

fn assert_mode(path: &Path, expected: u32, case: &str) {
    use std::os::unix::fs::PermissionsExt;

    let mode = fs::symlink_metadata(path).unwrap().permissions().mode() & 0o7777;
    assert!(
        mode == expected,
        "{case}: mode {mode:#o}, expected {expected:#o}"
    );
}

/// A regular entry whose path ends in `/` is a directory under every header
/// format; old v7 and GNU archives write directories that way.
#[test]
fn a_regular_entry_ending_in_a_slash_is_a_directory() {
    for new_header in [tar::Header::new_gnu, tar::Header::new_old] {
        assert_slash_entries_are_directories(new_header);
    }
}

#[test]
fn a_ustar_regular_entry_ending_in_a_slash_is_a_directory() {
    assert_slash_entries_are_directories(tar::Header::new_ustar);
}

/// Extract a regular entry and an explicit directory entry whose path ends in
/// `/`, with headers made by `new_header`, and check each is a new directory.
fn assert_slash_entries_are_directories(new_header: fn() -> tar::Header) {
    let expected_mode = staged_directory_mode();
    for source in [None, Some("prefix/tree")] {
        for kind in [tar::EntryType::Directory, tar::EntryType::Regular] {
            let archive = tar_archive_with_modes(
                new_header,
                &[(kind, "prefix/tree/directory/", "", SLASH_ENTRY_MODE)],
            );
            let staging = tempfile::tempdir().unwrap();

            let result = extract_tar_payload(archive.path(), staging.path(), source);

            result.unwrap_or_else(|err| panic!("{source:?} {kind:?}: {err}"));
            let directory = staging.path().join(if source.is_some() {
                "tree/directory"
            } else {
                "prefix/tree/directory"
            });
            assert!(
                directory.symlink_metadata().unwrap().is_dir(),
                "{source:?} {kind:?}"
            );
            assert_mode(&directory, expected_mode, &format!("{source:?} {kind:?}"));
        }
    }
}

#[test]
fn a_regular_entry_ending_in_a_slash_keeps_an_existing_directory_mode() {
    let expected_mode = staged_directory_mode();
    for new_header in [tar::Header::new_gnu, tar::Header::new_old] {
        for source in [None, Some("prefix/tree")] {
            for kind in [tar::EntryType::Directory, tar::EntryType::Regular] {
                let archive = tar_archive_with_modes(
                    new_header,
                    &[
                        (
                            tar::EntryType::Directory,
                            "prefix/tree/directory",
                            "",
                            0o755,
                        ),
                        (kind, "prefix/tree/directory/", "", SLASH_ENTRY_MODE),
                    ],
                );
                let staging = tempfile::tempdir().unwrap();

                let result = extract_tar_payload(archive.path(), staging.path(), source);

                result.unwrap_or_else(|err| panic!("{source:?} {kind:?}: {err}"));
                let directory = staging.path().join(if source.is_some() {
                    "tree/directory"
                } else {
                    "prefix/tree/directory"
                });
                assert_mode(&directory, expected_mode, &format!("{source:?} {kind:?}"));
            }
        }
    }
}

#[test]
fn a_regular_entry_ending_in_a_slash_over_a_link_is_refused_as_a_directory_is() {
    let expected_mode = staged_directory_mode();
    for new_header in [tar::Header::new_gnu, tar::Header::new_old] {
        for source in [None, Some("prefix/tree")] {
            for kind in [tar::EntryType::Directory, tar::EntryType::Regular] {
                let archive = tar_archive_with_modes(
                    new_header,
                    &[
                        (tar::EntryType::Directory, "prefix/tree/real", "", 0o755),
                        (tar::EntryType::Symlink, "prefix/tree/link", "real", 0o777),
                        (kind, "prefix/tree/link/", "", SLASH_ENTRY_MODE),
                    ],
                );
                let staging = tempfile::tempdir().unwrap();

                let result = extract_tar_payload(archive.path(), staging.path(), source);

                let tree = staging.path().join(if source.is_some() {
                    "tree"
                } else {
                    "prefix/tree"
                });
                assert_eq!(
                    result.unwrap_err().to_string(),
                    format!(
                        "tar payload parent is not a real directory: {}",
                        tree.join("link").display()
                    ),
                    "{source:?} {kind:?}"
                );
                assert_eq!(fs::read_link(tree.join("link")).unwrap(), Path::new("real"));
                assert_mode(
                    &tree.join("real"),
                    expected_mode,
                    &format!("{source:?} {kind:?}"),
                );
            }
        }
    }
}

#[test]
fn a_symlink_entry_ending_in_a_slash_is_refused() {
    let headers: [fn() -> tar::Header; 3] = [
        tar::Header::new_gnu,
        tar::Header::new_old,
        tar::Header::new_ustar,
    ];
    for new_header in headers {
        for source in [None, Some("prefix/tree")] {
            let archive = tar_archive_with_modes(
                new_header,
                &[
                    (tar::EntryType::Directory, "prefix/tree/real", "", 0o755),
                    (tar::EntryType::Symlink, "prefix/tree/link/", "real", 0o777),
                ],
            );
            let staging = tempfile::tempdir().unwrap();

            let result = extract_tar_payload(archive.path(), staging.path(), source);

            let tree = if source.is_some() {
                "tree"
            } else {
                "prefix/tree"
            };
            assert_eq!(
                result.unwrap_err().to_string(),
                "tar payload entry ends in '/' but is not a directory: prefix/tree/link/",
                "{source:?}"
            );
            assert_eq!(
                fs::symlink_metadata(staging.path().join(tree).join("link"))
                    .unwrap_err()
                    .kind(),
                std::io::ErrorKind::NotFound,
                "{source:?}"
            );
        }
    }
}

#[test]
fn extract_tar_payload_rejects_corrupt_or_truncated_archives() {
    use std::io::{Seek, Write};

    for length in [100, 512, 513] {
        let archive = tar_archive(&[(tar::EntryType::Regular, "tree/file", &"x".repeat(1024))]);
        archive.as_file().set_len(length).unwrap();
        let staging = tempfile::tempdir().unwrap();

        let result = extract_tar_payload(archive.path(), staging.path(), None);

        assert!(result.is_err(), "accepted truncation at {length}");
    }
    let archive = tar_archive(&[(tar::EntryType::Regular, "tree/file", "data")]);
    let mut file = archive.reopen().unwrap();
    file.rewind().unwrap();
    file.write_all(b"corrupt-checksum").unwrap();
    let staging = tempfile::tempdir().unwrap();

    let result = extract_tar_payload(archive.path(), staging.path(), None);

    result.unwrap_err();
    assert_eq!(fs::read_dir(staging.path()).unwrap().count(), 0);
}

/// The link targets each generated archive's two symlinks take.
const LINK_TARGETS: [&str; 8] = [
    "..",
    "../..",
    "../../outside",
    "up/../outside",
    "./up/../../outside",
    "real",
    "link",
    "missing",
];

/// One case per source and `up` target; each tries every `link` target, entry
/// order and kind.
#[rstest::rstest]
fn extract_tar_payload_generated_link_orders_cannot_modify_outside_staging(
    #[values(None, Some("prefix/tree"))] source: Option<&str>,
    #[values(0, 1, 2, 3, 4, 5, 6, 7)] up: usize,
) {
    use std::os::unix::fs::PermissionsExt;

    let up = LINK_TARGETS[up];
    for link in LINK_TARGETS {
        for order in [
            [0, 1, 2],
            [0, 2, 1],
            [1, 0, 2],
            [1, 2, 0],
            [2, 0, 1],
            [2, 1, 0],
        ] {
            for kind in [tar::EntryType::Regular, tar::EntryType::Directory] {
                let temp = tempfile::tempdir().unwrap();
                let staging = temp.path().join("staging");
                let outside = temp.path().join("outside");
                fs::create_dir(&staging).unwrap();
                fs::create_dir(&outside).unwrap();
                fs::write(outside.join("canary"), b"untouched").unwrap();
                fs::set_permissions(outside.join("canary"), fs::Permissions::from_mode(0o600))
                    .unwrap();
                let entries = [
                    (tar::EntryType::Symlink, "prefix/tree/up", up),
                    (tar::EntryType::Symlink, "prefix/tree/link", link),
                    (kind, "prefix/tree/link/new", "payload"),
                ];
                let archive = tar_archive(&order.map(|index| entries[index]));

                let _result = extract_tar_payload(archive.path(), &staging, source);

                assert_eq!(
                    fs::read(outside.join("canary")).unwrap(),
                    b"untouched",
                    "{source:?} {up} {link} {order:?} {kind:?}"
                );
                assert_eq!(
                    fs::metadata(outside.join("canary"))
                        .unwrap()
                        .permissions()
                        .mode()
                        & 0o777,
                    0o600
                );
                assert_eq!(fs::read_dir(&outside).unwrap().count(), 1);
            }
        }
    }
}

#[test]
fn extract_tar_payload_rejects_special_entries() {
    for kind in [
        tar::EntryType::Link,
        tar::EntryType::Fifo,
        tar::EntryType::Char,
        tar::EntryType::Block,
        tar::EntryType::Continuous,
        tar::EntryType::new(b'?'),
    ] {
        let archive = tar_archive(&[(kind, "prefix/tree/special", "target")]);
        let staging = tempfile::tempdir().unwrap();

        let result = extract_tar_payload(archive.path(), staging.path(), Some("prefix/tree"));

        assert!(result.is_err(), "accepted {kind:?}");
        assert!(!staging.path().join("tree/special").exists());
    }
}

#[test]
fn extract_tar_payload_rejects_remapped_symlink_escape() {
    let archive = tar_archive(&[
        (tar::EntryType::Symlink, "prefix/tree/link", "../../outside"),
        (
            tar::EntryType::Regular,
            "prefix/tree/link/escaped",
            "payload",
        ),
    ]);
    let temp = tempfile::tempdir().expect("temp dir");
    let staging = temp.path().join("staging");
    let outside = temp.path().join("outside");
    fs::create_dir(&staging).expect("create staging");
    fs::create_dir(&outside).expect("create outside");

    let result = extract_tar_payload(archive.path(), &staging, Some("prefix/tree"));

    assert!(!outside.join("escaped").exists(), "wrote outside staging");
    assert!(matches!(result, Err(TarExtractError(_))));
    assert_eq!(
        fs::symlink_metadata(staging.join("tree/link"))
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::NotFound
    );
}

#[test]
fn extract_tar_payload_rejects_escape_with_leading_dot() {
    let archive = tar_archive(&[
        (tar::EntryType::Symlink, "./tree/link", "../../outside"),
        (tar::EntryType::Regular, "./tree/link/escaped", "payload"),
    ]);
    let temp = tempfile::tempdir().expect("temp dir");
    let staging = temp.path().join("staging");
    let outside = temp.path().join("outside");
    fs::create_dir(&staging).expect("create staging");
    fs::create_dir(&outside).expect("create outside");

    let result = extract_tar_payload(archive.path(), &staging, None);

    assert!(!outside.join("escaped").exists(), "wrote outside staging");
    assert!(matches!(result, Err(TarExtractError(_))));
    assert_eq!(
        fs::symlink_metadata(staging.join("tree/link"))
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::NotFound
    );
}

#[test]
fn extract_tar_payload_rejects_symlink_as_directory_or_file_destination() {
    for kind in [tar::EntryType::Regular, tar::EntryType::Directory] {
        let archive = tar_archive(&[
            (tar::EntryType::Directory, "prefix/tree/real", ""),
            (tar::EntryType::Symlink, "prefix/tree/link", "real"),
            (kind, "prefix/tree/link", ""),
        ]);
        let staging = tempfile::tempdir().expect("staging dir");

        let result = extract_tar_payload(archive.path(), staging.path(), Some("prefix/tree"));

        assert!(matches!(result, Err(TarExtractError(_))));
        assert_eq!(
            fs::read_link(staging.path().join("tree/link")).unwrap(),
            Path::new("real")
        );
        assert!(staging.path().join("tree/real").is_dir());
    }
}

#[test]
fn extract_tar_payload_rejects_writes_through_symlink_ancestors() {
    for source_path in [None, Some("prefix/tree")] {
        for kind in [tar::EntryType::Regular, tar::EntryType::Directory] {
            let archive = tar_archive(&[
                (tar::EntryType::Directory, "prefix/tree/real", ""),
                (tar::EntryType::Symlink, "prefix/tree/link", "real"),
                (kind, "prefix/tree/link/child", ""),
            ]);
            let staging = tempfile::tempdir().expect("staging dir");

            let result = extract_tar_payload(archive.path(), staging.path(), source_path);

            let tree = staging.path().join(if source_path.is_some() {
                "tree"
            } else {
                "prefix/tree"
            });
            assert!(
                !tree.join("real/child").exists(),
                "followed a symlink parent"
            );
            assert!(matches!(result, Err(TarExtractError(_))));
        }
    }
}

#[test]
fn extract_tar_payload_rejects_symlink_chain_write_escape() {
    let archive = tar_archive(&[
        (tar::EntryType::Symlink, "prefix/tree/up", ".."),
        (tar::EntryType::Symlink, "prefix/tree/link", "up/../outside"),
        (
            tar::EntryType::Regular,
            "prefix/tree/link/escaped",
            "payload",
        ),
    ]);
    let temp = tempfile::tempdir().expect("temp dir");
    let staging = temp.path().join("staging");
    let outside = temp.path().join("outside");
    fs::create_dir(&staging).expect("create staging");
    fs::create_dir(&outside).expect("create outside");

    let result = extract_tar_payload(archive.path(), &staging, Some("prefix/tree"));

    assert!(
        !outside.join("escaped").exists(),
        "wrote through symlink chain"
    );
    assert!(matches!(result, Err(TarExtractError(_))));
}

#[test]
fn extract_tar_payload_preserves_nested_files_and_relative_links() {
    let archive = tar_archive(&[
        (
            tar::EntryType::Symlink,
            "prefix/tree/README",
            "guide/readme",
        ),
        (
            tar::EntryType::Symlink,
            "prefix/tree/bin/readme",
            "../guide/readme",
        ),
        (
            tar::EntryType::Regular,
            "prefix/tree/guide/readme",
            "readme",
        ),
        (tar::EntryType::Directory, "prefix/tree/docs", ""),
        (tar::EntryType::Regular, "unselected/file", "not selected"),
    ]);
    let staging = tempfile::tempdir().expect("staging dir");

    let tree = extract_tar_payload(archive.path(), staging.path(), Some("prefix/tree/"))
        .expect("extract subtree");

    assert_eq!(tree, staging.path().join("tree"));
    assert_eq!(fs::read(tree.join("guide/readme")).unwrap(), b"readme");
    assert_eq!(fs::read(tree.join("README")).unwrap(), b"readme");
    assert_eq!(fs::read(tree.join("bin/readme")).unwrap(), b"readme");
    assert_eq!(
        fs::read_link(tree.join("README")).unwrap(),
        Path::new("guide/readme")
    );
    assert_eq!(
        fs::read_link(tree.join("bin/readme")).unwrap(),
        Path::new("../guide/readme")
    );
    assert!(!staging.path().join("unselected").exists());
}

fn ok(link: &str, target: &str) {
    validate_tar_symlink_target(Path::new(link), Path::new(target))
        .unwrap_or_else(|err| panic!("expected {link} -> {target} to be safe, got: {err:?}"));
}

fn err(link: &str, target: &str) {
    validate_tar_symlink_target(Path::new(link), Path::new(target))
        .err()
        .unwrap_or_else(|| panic!("expected {link} -> {target} to be rejected"));
}

#[test]
fn safe_sibling_symlink_is_allowed() {
    // A `CLAUDE.md -> AGENTS.md` sibling link.
    ok("project/CLAUDE.md", "AGENTS.md");
}

#[test]
fn safe_within_subtree_symlink_is_allowed() {
    ok("project/wrappers/cli.sh", "../utils/wrapper.sh");
    ok("project/wrappers/cli.sh", "./helper.sh");
}

#[test]
fn absolute_target_is_rejected() {
    err("project/x", "/etc/passwd");
}

#[test]
fn parent_escape_is_rejected() {
    err("project/x", "../../../etc/passwd");
    err("project/x", "../..");
}

#[test]
fn empty_target_is_rejected() {
    err("project/x", "");
}

#[test]
fn extract_tar_payload_handles_nested_file_without_directory_entry() {
    let archive = tempfile::NamedTempFile::new().expect("archive temp file");
    {
        let mut builder = tar::Builder::new(archive.reopen().expect("reopen archive"));
        let contents = b"wheel bytes";
        let mut header = tar::Header::new_gnu();
        header
            .set_path("local_wheels/example_sdk.whl")
            .expect("set path");
        header.set_size(contents.len() as u64);
        header.set_cksum();
        builder
            .append(&header, contents.as_slice())
            .expect("append tar entry");
        builder.finish().expect("finish archive");
    }

    let dst = tempfile::tempdir().expect("staging dir");
    let staged =
        extract_tar_payload(archive.path(), dst.path(), None).expect("extract nested payload");

    assert_eq!(
        staged.file_name().and_then(|name| name.to_str()),
        Some("local_wheels")
    );
    let extracted = staged.join("example_sdk.whl");
    assert_eq!(
        std::fs::read(&extracted)
            .unwrap_or_else(|err| panic!("read {}: {err}", extracted.display())),
        b"wheel bytes",
    );
}

#[test]
fn extract_tar_payload_selects_requested_nested_file() {
    let archive = tempfile::NamedTempFile::new().expect("archive temp file");
    {
        let mut builder = tar::Builder::new(archive.reopen().expect("reopen archive"));
        let contents = b"wheel bytes";
        let mut header = tar::Header::new_gnu();
        header
            .set_path("local_wheels/example_sdk.whl")
            .expect("set path");
        header.set_size(contents.len() as u64);
        header.set_cksum();
        builder
            .append(&header, contents.as_slice())
            .expect("append tar entry");
        builder.finish().expect("finish archive");
    }

    let dst = tempfile::tempdir().expect("staging dir");
    let staged = extract_tar_payload(
        archive.path(),
        dst.path(),
        Some("local_wheels/example_sdk.whl"),
    )
    .expect("extract requested source path");

    assert_eq!(
        staged.file_name().and_then(|name| name.to_str()),
        Some("example_sdk.whl")
    );
    assert!(!dst.path().join("local_wheels").exists());
    assert_eq!(
        std::fs::read(&staged).unwrap_or_else(|err| panic!("read {}: {err}", staged.display())),
        b"wheel bytes",
    );
}

#[test]
fn extract_tar_payload_selects_requested_nested_directory_contents() {
    let archive = tempfile::NamedTempFile::new().expect("archive temp file");
    {
        let mut builder = tar::Builder::new(archive.reopen().expect("reopen archive"));
        let contents = b"tool bytes";
        let mut header = tar::Header::new_gnu();
        header.set_path("tools/bin/tool").expect("set path");
        header.set_size(contents.len() as u64);
        header.set_cksum();
        builder
            .append(&header, contents.as_slice())
            .expect("append tar entry");
        builder.finish().expect("finish archive");
    }

    let dst = tempfile::tempdir().expect("staging dir");
    let staged = extract_tar_payload(archive.path(), dst.path(), Some("tools"))
        .expect("extract requested directory source path");

    assert_eq!(
        staged.file_name().and_then(|name| name.to_str()),
        Some("tools")
    );
    assert_eq!(
        std::fs::read(staged.join("bin").join("tool")).expect("read nested tool"),
        b"tool bytes",
    );
}

/// Every path under `root`, relative to it, with what it is: a directory,
/// a file's contents or a link's target.
fn staged_tree(root: &Path) -> std::collections::BTreeMap<PathBuf, String> {
    fn walk(root: &Path, directory: &Path, tree: &mut std::collections::BTreeMap<PathBuf, String>) {
        for entry in fs::read_dir(directory).unwrap() {
            let path = entry.unwrap().path();
            let metadata = fs::symlink_metadata(&path).unwrap();
            let staged = if metadata.is_symlink() {
                format!("link {}", fs::read_link(&path).unwrap().display())
            } else if metadata.is_dir() {
                walk(root, &path, tree);
                "directory".to_owned()
            } else {
                format!(
                    "file {}",
                    String::from_utf8(fs::read(&path).unwrap()).unwrap()
                )
            };
            tree.insert(path.strip_prefix(root).unwrap().to_path_buf(), staged);
        }
    }
    let mut tree = std::collections::BTreeMap::new();
    walk(root, root, &mut tree);
    tree
}

/// A tree with a directory, a nested file, a link and an unselected sibling,
/// each entry spelled with `prefix` in front.
fn tree_archive(prefix: &str) -> tempfile::NamedTempFile {
    let paths = [
        "tree/",
        "tree/sub/",
        "tree/sub/file",
        "tree/link",
        "other/file",
    ]
    .map(|path| format!("{prefix}{path}"));
    let mut entries = vec![
        (tar::EntryType::Directory, paths[0].as_str(), ""),
        (tar::EntryType::Directory, paths[1].as_str(), ""),
        (tar::EntryType::Regular, paths[2].as_str(), "file"),
        (tar::EntryType::Symlink, paths[3].as_str(), "sub/file"),
        (tar::EntryType::Regular, paths[4].as_str(), "other"),
    ];
    if !prefix.is_empty() {
        // `tar -C dir .` writes the directory itself first.
        entries.insert(0, (tar::EntryType::Directory, prefix, ""));
    }
    tar_archive(&entries)
}

#[test]
fn source_path_selects_entries_spelled_with_a_leading_dot() {
    let plain = tree_archive("");
    let dotted = tree_archive("./");
    let plain_staging = tempfile::tempdir().unwrap();
    let dotted_staging = tempfile::tempdir().unwrap();

    let plain_tree = extract_tar_payload(plain.path(), plain_staging.path(), Some("tree")).unwrap();
    let dotted_tree = extract_tar_payload(dotted.path(), dotted_staging.path(), Some("tree"))
        .unwrap_or_else(|err| panic!("./tree/... with source path tree: {err}"));

    assert_eq!(dotted_tree, dotted_staging.path().join("tree"));
    assert_eq!(plain_tree, plain_staging.path().join("tree"));
    assert_eq!(
        staged_tree(dotted_staging.path()),
        staged_tree(plain_staging.path())
    );
    assert_eq!(fs::read(dotted_tree.join("link")).unwrap(), b"file");
}

#[test]
fn a_source_path_with_a_leading_dot_selects_as_without_it() {
    let archive = tree_archive("");
    let plain_staging = tempfile::tempdir().unwrap();
    extract_tar_payload(archive.path(), plain_staging.path(), Some("tree")).unwrap();

    for source in ["./tree", "./tree/", "././tree"] {
        let staging = tempfile::tempdir().unwrap();

        let tree = extract_tar_payload(archive.path(), staging.path(), Some(source))
            .unwrap_or_else(|err| panic!("source path {source}: {err}"));

        assert_eq!(tree, staging.path().join("tree"), "{source}");
        assert_eq!(
            staged_tree(staging.path()),
            staged_tree(plain_staging.path()),
            "{source}"
        );
    }
}

#[test]
fn source_path_selects_entries_spelled_with_and_without_a_leading_dot() {
    let archive = tar_archive(&[
        (tar::EntryType::Regular, "./tree/a", "a"),
        (tar::EntryType::Regular, "tree/b", "b"),
    ]);
    let staging = tempfile::tempdir().unwrap();

    let tree = extract_tar_payload(archive.path(), staging.path(), Some("tree")).unwrap();

    assert_eq!(fs::read(tree.join("a")).unwrap(), b"a");
    assert_eq!(fs::read(tree.join("b")).unwrap(), b"b");
}

#[test]
fn source_path_applies_the_link_check_to_entries_with_a_leading_dot() {
    for prefix in ["", "./"] {
        let link = format!("{prefix}prefix/tree/link");
        let archive = tar_archive(&[(tar::EntryType::Symlink, link.as_str(), "../../outside")]);
        let staging = tempfile::tempdir().unwrap();

        let result = extract_tar_payload(archive.path(), staging.path(), Some("prefix/tree"));

        assert_eq!(
            result.unwrap_err().to_string(),
            "tar payload symlink target escapes staging root: tree/link -> ../../outside",
            "{link}"
        );
        assert_eq!(fs::read_dir(staging.path()).unwrap().count(), 0, "{link}");

        // A guard on the check order: the entry path is refused for its `..`
        // before selection, so a leading `./` never reaches selection.
        let parent = format!("{prefix}../x");
        let archive = tar_archive(&[(tar::EntryType::Regular, parent.as_str(), "x")]);
        let staging = tempfile::tempdir().unwrap();

        let result = extract_tar_payload(archive.path(), staging.path(), Some("tree"));

        assert_eq!(
            result.unwrap_err().to_string(),
            format!("tar payload contains unsafe entry path: {parent}")
        );
        assert_eq!(fs::read_dir(staging.path()).unwrap().count(), 0, "{parent}");
    }
}
