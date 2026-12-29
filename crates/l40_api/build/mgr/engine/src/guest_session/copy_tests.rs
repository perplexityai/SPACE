use super::{copy_unpack_command, pack_copy_archive};
use std::path::Path;
use std::process::{Command, Stdio};

#[test]
fn copy_stream_preserves_links_without_reading_their_targets() {
    use std::fs;
    use std::os::unix::fs::PermissionsExt;

    let temp = tempfile::tempdir().unwrap();
    let staging = tempfile::tempdir().unwrap();
    let escape_target = format!(
        "up/../{}/canary",
        temp.path().file_name().unwrap().to_str().unwrap()
    );
    fs::write(
        temp.path().join("canary"),
        b"host secret must not be transferred",
    )
    .unwrap();
    let archive = crate::tar_symlink_tests::tar_archive(&[
        (tar::EntryType::Symlink, "prefix/tree/up", ".."),
        (
            tar::EntryType::Symlink,
            "prefix/tree/escape",
            &escape_target,
        ),
        (
            tar::EntryType::Symlink,
            "prefix/tree/relative",
            "nested/file with ' quotes",
        ),
        (tar::EntryType::Symlink, "prefix/tree/dangling", "missing"),
        (tar::EntryType::Symlink, "prefix/tree/cycle", "cycle"),
        (
            tar::EntryType::Regular,
            "prefix/tree/nested/file with ' quotes",
            "payload",
        ),
    ]);
    let tree =
        crate::extract_tar_payload(archive.path(), staging.path(), Some("prefix/tree")).unwrap();
    assert_eq!(
        fs::read(tree.join("escape")).unwrap(),
        b"host secret must not be transferred"
    );

    // The producer and consumer a build uses, without needing a VM.
    for source in [
        &tree.join("escape"),
        &tree,
        &tree.join("nested/file with ' quotes"),
    ] {
        let guest = tempfile::Builder::new()
            .prefix("guest ' ")
            .tempdir()
            .unwrap();
        let copied = guest.path().join(source.file_name().unwrap());
        let mut receiver = Command::new("sh")
            .args(["-c", &copy_unpack_command(guest.path().to_str().unwrap())])
            .stdin(Stdio::piped())
            .spawn()
            .unwrap();
        pack_copy_archive(source, receiver.stdin.take().unwrap()).unwrap();
        assert!(receiver.wait().unwrap().success());

        if source == &tree {
            for name in ["up", "escape", "relative", "dangling", "cycle"] {
                assert_eq!(
                    fs::read_link(copied.join(name)).unwrap(),
                    fs::read_link(tree.join(name)).unwrap()
                );
            }
            assert_eq!(fs::read(copied.join("relative")).unwrap(), b"payload");
            assert_eq!(
                fs::metadata(copied.join("relative"))
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777,
                0o755
            );
        } else if source.is_symlink() {
            assert!(
                copied.is_symlink(),
                "outside host sentinel was copied as a regular file"
            );
            assert_eq!(fs::read_link(copied).unwrap(), Path::new(&escape_target));
        } else {
            assert_eq!(fs::read(copied).unwrap(), b"payload");
        }
    }
    pack_copy_archive(&tree.join("missing"), std::io::sink()).unwrap_err();
}
