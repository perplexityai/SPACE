use super::*;
use std::io::Write;

// Another user who may write the directory replaces the temporary name during
// the upload, with a file or a symlink to one the writer can read. The
// bind-mount fallback must copy only the uploaded bytes, and leave the
// substitute alone.
#[test]
fn the_fallback_copies_the_uploaded_inode_whatever_its_name_now_names() {
    for substitute_with_symlink in [false, true] {
        let directory = pplx_space_test_env::disk_tempdir().unwrap();
        let temporary = directory.path().join(".destination.spaced-upload");
        let mut upload = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&temporary)
            .unwrap();
        upload.write_all(b"uploaded").unwrap();
        // The upload leaves O_DIRECT on where the filesystem takes it; the
        // copy must still read the unaligned tail.
        #[cfg(target_os = "linux")]
        let _direct = super::super::upload::set_direct_io(&upload, true);

        std::fs::remove_file(&temporary).unwrap();
        let secret = directory.path().join("secret");
        std::fs::write(&secret, b"readable by the writer only").unwrap();
        if substitute_with_symlink {
            std::os::unix::fs::symlink(&secret, &temporary).unwrap();
        } else {
            std::fs::write(&temporary, b"substituted").unwrap();
        }

        let destination = directory.path().join("destination");
        std::fs::write(&destination, b"previous content").unwrap();
        let target = std::fs::OpenOptions::new()
            .write(true)
            .open(&destination)
            .unwrap();
        copy_upload_in_place(&upload, target, &temporary, None).unwrap();

        assert_eq!(std::fs::read(&destination).unwrap(), b"uploaded");
        assert!(
            std::fs::symlink_metadata(&temporary).is_ok(),
            "the substitute is not removed"
        );
        assert_eq!(
            std::fs::read(&secret).unwrap(),
            b"readable by the writer only"
        );
    }
}

// Without a substitute, the fallback removes the temporary file it copied.
#[test]
fn the_fallback_applies_the_mode_and_removes_the_temporary_file_it_copied() {
    use std::os::unix::fs::PermissionsExt;
    let directory = tempfile::tempdir().unwrap();
    let temporary = directory.path().join(".destination.spaced-upload");
    let mut upload = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&temporary)
        .unwrap();
    upload.write_all(b"uploaded").unwrap();
    let destination = directory.path().join("destination");
    std::fs::write(&destination, b"previous content").unwrap();
    let target = std::fs::OpenOptions::new()
        .write(true)
        .open(&destination)
        .unwrap();
    std::fs::set_permissions(&destination, std::fs::Permissions::from_mode(0o644)).unwrap();
    copy_upload_in_place(&upload, target, &temporary, Some(0o600)).unwrap();
    let mode = std::fs::metadata(&destination)
        .unwrap()
        .permissions()
        .mode();
    assert_eq!(mode & 0o7777, 0o600);
    assert_eq!(std::fs::read(&destination).unwrap(), b"uploaded");
    std::fs::symlink_metadata(&temporary).unwrap_err();
}

// Every way a write reaches its destination applies the mode, whatever the
// umask and the destination's own mode.
#[tokio::test]
async fn a_requested_mode_is_in_force_before_any_content() {
    use std::os::unix::fs::PermissionsExt;
    let mode_of = |path: &Path| std::fs::metadata(path).unwrap().permissions().mode() & 0o7777;
    let directory = tempfile::tempdir().unwrap();
    let path = |name: &str| directory.path().join(name);
    let owner = nix::unistd::Uid::effective().as_raw();
    std::fs::write(path("existing"), b"old").unwrap();
    std::fs::set_permissions(path("existing"), std::fs::Permissions::from_mode(0o644)).unwrap();
    // A second link keeps the write in place.
    std::fs::write(path("linked"), b"old").unwrap();
    std::fs::hard_link(path("linked"), path("link")).unwrap();
    for (name, replaces) in [("new", true), ("existing", true), ("linked", false)] {
        for mode in [0o600, 0o777, 0o400] {
            if name == "new" {
                let _ = std::fs::remove_file(path(name));
            } else {
                std::fs::set_permissions(path(name), std::fs::Permissions::from_mode(0o644))
                    .unwrap();
            }
            let WriteTarget { file, replacement } = open_write_target(
                path(name),
                false,
                Some(mode),
                owner,
                tokio_util::task::TaskTracker::new(),
            )
            .await
            .unwrap();
            assert_eq!(replacement.is_some(), replaces, "{name}");
            let mut file = file.into_std().await;
            assert_eq!(
                file.metadata().unwrap().permissions().mode() & 0o7777,
                if replaces { 0o600 } else { mode },
                "{name}: an upload stays owner-only until it is complete"
            );
            file.write_all(b"new").unwrap();
            drop(file);
            if let Some(replacement) = replacement {
                replacement.commit().await.unwrap();
            }
            assert_eq!(mode_of(&path(name)), mode, "{name}");
            std::fs::set_permissions(path(name), std::fs::Permissions::from_mode(0o600)).unwrap();
            assert_eq!(std::fs::read(path(name)).unwrap(), b"new", "{name}");
        }
    }
}

// A mode never lands on a device or a FIFO the destination happens to name.
#[test]
fn an_in_place_mode_empties_only_regular_files() {
    use std::os::unix::fs::PermissionsExt;
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("file");
    std::fs::write(&path, b"old").unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o640)).unwrap();
    let file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
    empty_with_mode(&file, Some(0o604)).unwrap();
    let metadata = std::fs::metadata(&path).unwrap();
    assert_eq!(
        (metadata.len(), metadata.permissions().mode() & 0o7777),
        (0, 0o604)
    );
    let fifo = directory.path().join("fifo");
    nix::unistd::mkfifo(&fifo, nix::sys::stat::Mode::S_IRWXU).unwrap();
    let _reader = std::os::unix::fs::OpenOptionsExt::custom_flags(
        std::fs::OpenOptions::new().read(true),
        libc::O_NONBLOCK,
    )
    .open(&fifo)
    .unwrap();
    let error = open_in_place_with_mode(&fifo, 0o600).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
    let mode = std::fs::metadata(&fifo).unwrap().permissions().mode();
    assert_eq!(mode & 0o7777, 0o700);
}
