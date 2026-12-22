use super::*;
use std::io::Write;
use std::os::unix::fs::{MetadataExt, symlink};
use std::path::PathBuf;

fn receive_fixture() -> Option<PathBuf> {
    const FIXTURE: &str = "SPACE_NODEMGR_RECEIVE_TEST_BTRFS_DIR";
    if let Some(path) = std::env::var_os(FIXTURE).filter(|path| !path.is_empty()) {
        return Some(path.into());
    }
    let required = std::env::var_os(pplx_space_test_env::REQUIRE_TEST_PRIVILEGE)
        .is_some_and(|value| !value.is_empty() && value != "0");
    assert!(
        !required,
        "CI requires receive coverage: set {FIXTURE} through the disposable Btrfs fixture wrapper"
    );
    eprintln!("SKIPPED: set {FIXTURE} to a disposable btrfs directory");
    None
}

#[test]
#[ignore = "requires root and an explicitly supplied disposable btrfs fixture directory"]
fn receive_keeps_destination_identity_through_scrub_and_publication() {
    let Some(fixture) = receive_fixture() else {
        return;
    };
    assert!(nix::unistd::geteuid().is_root());
    let temp = tempfile::tempdir_in(fixture).unwrap();
    let fixture = temp.path().canonicalize().unwrap();
    let parent = trusted_paths::open_directory(&fixture).unwrap();
    let host_tmp = std::fs::metadata("/tmp").unwrap();
    // Use the real incremental stream: receiving must still resolve the
    // template outside the destination, not silently fall back to a full copy.
    btrfs::create(&parent, "template".as_ref()).unwrap();
    let template = directory(&parent, "template".as_ref()).unwrap();
    std::fs::write(fixture.join("template/rootfs.ext4"), b"template").unwrap();
    btrfs::set_readonly(&template, true).unwrap();
    let result = std::panic::catch_unwind(|| {
        for replacement in [
            "unchanged",
            "symlink",
            "directory",
            "during-symlink",
            "during-directory",
            "cancel",
        ] {
            let case = fixture.join(replacement);
            std::fs::create_dir(&case).unwrap();
            let case_fd = trusted_paths::open_directory(&case).unwrap();
            btrfs::snapshot(&template, &case_fd, "source".as_ref(), false).unwrap();
            std::fs::write(case.join("source/rootfs.ext4"), b"restored data").unwrap();
            let source = directory(&case_fd, "source".as_ref()).unwrap();
            btrfs::snapshot(&source, &case_fd, "instance.ro".as_ref(), true).unwrap();
            let snapshot = directory(&case_fd, "instance.ro".as_ref()).unwrap();
            let stream = File::create(case.join("stream")).unwrap();
            btrfs::send(&template, &snapshot, &stream).unwrap();
            drop(snapshot);
            let parent = crate::service::btrfs_send_stream::incremental_parent_uuid(
                &File::open(case.join("stream")).unwrap(),
            )
            .unwrap();
            remove_at(&case_fd, "instance.ro".as_ref()).unwrap();
            let destination = case.join("destination");
            std::fs::create_dir(&destination).unwrap();
            std::fs::create_dir(destination.join("instance")).unwrap();
            std::fs::write(destination.join("instance/stale"), b"scrub me").unwrap();
            let receive = ReceiveRoot::open(&destination).unwrap();
            // Cancellation before admission cannot erase the old instance.
            let cancelled = CancellationToken::new();
            cancelled.cancel();
            assert_eq!(
                receive
                    .receive(
                        File::open(case.join("stream")).unwrap(),
                        parent,
                        Some(&cancelled)
                    )
                    .unwrap_err()
                    .code(),
                tonic::Code::Cancelled,
            );
            assert!(destination.join("instance/stale").exists());

            // Validation fails before scrub, so a partial stream cannot erase
            // the previous instance or create a receive landing.
            let bytes = std::fs::read(case.join("stream")).unwrap();
            std::fs::write(case.join("partial"), &bytes[..bytes.len() / 2]).unwrap();
            receive
                .receive(File::open(case.join("partial")).unwrap(), parent, None)
                .unwrap_err();
            assert!(destination.join("instance/stale").exists());
            assert!(!destination.join("instance.ro").exists());
            remove_at(&receive.directory, "instance.ro".as_ref()).unwrap();
            let mut original = destination.clone();
            let result = if replacement.starts_with("during-") || replacement == "cancel" {
                // Stop the real receiver after its first SNAPSHOT command,
                // not merely before exec: realpath-based pseudo-pinning can
                // pass the earlier replacement cases and still fail here.
                let (input, output) = nix::unistd::pipe2(nix::fcntl::OFlag::O_CLOEXEC).unwrap();
                let mut output = File::from(output);
                let cancel = CancellationToken::new();
                std::thread::scope(|scope| {
                    // Admission now requires a complete immutable file. Test
                    // destination pinning during exec separately, feeding the
                    // already validated fixture through a controllable pipe.
                    ValidatedStream::prepare(
                        &receive.directory,
                        &File::open(case.join("stream")).unwrap(),
                        parent,
                        None,
                        None,
                        std::time::Instant::now() + crate::host_command::MUTATION_BUDGET,
                    )
                    .unwrap();
                    let receiver = scope.spawn(|| {
                        receive.receive_validated(ValidatedStream(File::from(input)), Some(&cancel))
                    });
                    // Protocol v1: 17-byte stream header, 10-byte command
                    // header, then the first command's declared payload.
                    let first = 27 + u32::from_le_bytes(bytes[17..21].try_into().unwrap()) as usize;
                    output.write_all(&bytes[..first]).unwrap();
                    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
                    while !destination.join("instance.ro").exists()
                        && !receiver.is_finished()
                        && std::time::Instant::now() < deadline
                    {
                        std::thread::sleep(std::time::Duration::from_millis(5));
                    }
                    let started = destination.join("instance.ro").exists();
                    if started {
                        if replacement == "cancel" {
                            cancel.cancel();
                        } else {
                            original =
                                replace_destination(&destination, replacement.ends_with("symlink"))
                                    .unwrap();
                            output.write_all(&bytes[first..]).unwrap();
                        }
                    }
                    drop(output);
                    let result = receiver.join().unwrap();
                    assert!(started, "receiver did not create its landing: {result:?}");
                    result
                })
            } else {
                if replacement != "unchanged" {
                    original = replace_destination(&destination, replacement == "symlink").unwrap();
                }
                receive.receive(File::open(case.join("stream")).unwrap(), parent, None)
            };
            if replacement.ends_with("symlink") || replacement.ends_with("directory") {
                assert!(
                    std::fs::read_dir(&destination).unwrap().next().is_none(),
                    "{replacement}: receive mutated the replacement directory: {result:?}"
                );
            }
            if replacement == "cancel" {
                result.unwrap_err();
                assert!(!original.join("instance").exists());
                receive
                    .receive(File::open(case.join("stream")).unwrap(), parent, None)
                    .unwrap();
            } else {
                result.unwrap();
            }
            assert_eq!(
                std::fs::read(original.join("instance/rootfs.ext4")).unwrap(),
                b"restored data"
            );
            assert!(!original.join("instance/stale").exists());
            assert!(!original.join("instance.ro").exists());
        }
        let after = std::fs::metadata("/tmp").unwrap();
        assert_eq!((host_tmp.dev(), host_tmp.ino()), (after.dev(), after.ino()));
    });
    // A deliberately failing red run must not strand subvolumes either.
    for name in super::super::entries(&parent).unwrap() {
        remove_at(&parent, &name).unwrap();
    }
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}

/// A stream an older node-manager stored after the kernel restarted its send
/// (its partial output, then a complete stream) restores from the complete
/// stream; a valid stream receives as before; a stream with no complete part
/// still fails.
#[test]
#[ignore = "requires root and an explicitly supplied disposable btrfs fixture directory"]
fn a_restarted_send_restores_from_its_complete_stream() {
    let Some(fixture) = receive_fixture() else {
        return;
    };
    assert!(nix::unistd::geteuid().is_root());
    let temp = tempfile::tempdir_in(fixture).unwrap();
    let fixture = temp.path().canonicalize().unwrap();
    let parent = trusted_paths::open_directory(&fixture).unwrap();
    btrfs::create(&parent, "template".as_ref()).unwrap();
    let template = directory(&parent, "template".as_ref()).unwrap();
    std::fs::write(fixture.join("template/rootfs.ext4"), b"template").unwrap();
    btrfs::set_readonly(&template, true).unwrap();
    let result = std::panic::catch_unwind(|| {
        btrfs::snapshot(&template, &parent, "source".as_ref(), false).unwrap();
        std::fs::write(fixture.join("source/rootfs.ext4"), b"restored data").unwrap();
        let source = directory(&parent, "source".as_ref()).unwrap();
        btrfs::snapshot(&source, &parent, "instance.ro".as_ref(), true).unwrap();
        let snapshot = directory(&parent, "instance.ro".as_ref()).unwrap();
        let stream = File::create(fixture.join("stream")).unwrap();
        btrfs::send(&template, &snapshot, &stream).unwrap();
        drop(snapshot);
        remove_at(&parent, "instance.ro".as_ref()).unwrap();
        let bytes = std::fs::read(fixture.join("stream")).unwrap();
        let cut = bytes.len() / 2;

        for (case, staged, expected) in [
            ("valid", bytes.clone(), Some(None)),
            (
                "restarted",
                [&bytes[..cut], &bytes[..]].concat(),
                Some(Some(cut as u64)),
            ),
            // Restarted inside the first command: the parent is read from
            // the complete stream, as node-manager reads it.
            (
                "restarted-early",
                [&bytes[..20], &bytes[..]].concat(),
                Some(Some(20)),
            ),
            ("partial", bytes[..cut].to_vec(), None),
        ] {
            let destination = fixture.join(case);
            std::fs::create_dir_all(destination.join("snapshot")).unwrap();
            let staged_path = destination.join("snapshot/rootfs.btrfs-send");
            std::fs::write(&staged_path, &staged).unwrap();
            let (stream_parent, salvaged_offset) =
                crate::service::btrfs_send_stream::received_stream_parent_and_offset(
                    &File::open(&staged_path).unwrap(),
                    &|| false,
                )
                .unwrap();
            assert!(stream_parent.is_some(), "{case}");
            let receive = ReceiveRoot::open(&destination).unwrap();
            let received = receive.receive_staged(stream_parent, salvaged_offset, None, None);
            match expected {
                Some(salvaged) => {
                    assert_eq!(received.unwrap(), salvaged, "{case}");
                    assert_eq!(
                        std::fs::read(destination.join("instance/rootfs.ext4")).unwrap(),
                        b"restored data",
                        "{case}"
                    );
                    assert!(!destination.join("instance.ro").exists(), "{case}");
                }
                None => {
                    received.unwrap_err();
                    assert!(!destination.join("instance").exists(), "{case}");
                }
            }
        }
    });
    // A deliberately failing red run must not strand subvolumes either.
    for case in ["valid", "restarted", "restarted-early", "partial"] {
        let Ok(dir) = trusted_paths::open_directory(&fixture.join(case)) else {
            continue;
        };
        for name in super::super::entries(&dir).unwrap() {
            let _ = remove_at(&dir, &name);
        }
    }
    for name in super::super::entries(&parent).unwrap() {
        remove_at(&parent, &name).unwrap();
    }
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}

#[test]
#[ignore = "requires an explicitly supplied disposable btrfs fixture directory"]
fn validation_pins_bytes_and_rejects_before_scrubbing() {
    use std::io::Read;

    let Some(fixture) = receive_fixture() else {
        return;
    };
    let temp = tempfile::tempdir_in(fixture).unwrap();
    let root = ReceiveRoot::open(temp.path()).unwrap();
    let bytes = build_test_send_stream(1, b"instance.ro", uuid::Uuid::from_bytes([1; 16]), None);
    let source_path = temp.path().join("stream");
    std::fs::write(&source_path, &bytes).unwrap();
    let deadline = || std::time::Instant::now() + crate::host_command::MUTATION_BUDGET;
    // Full stream targeting `instance.ro`: no parent is expected.
    let mut prepared = ValidatedStream::prepare(
        &root.directory,
        &File::open(&source_path).unwrap(),
        None,
        None,
        None,
        deadline(),
    )
    .unwrap();
    // Mutation through another descriptor must not change receive's input.
    std::fs::write(&source_path, b"replacement").unwrap();
    let mut actual = Vec::new();
    prepared.0.read_to_end(&mut actual).unwrap();
    assert_eq!(actual, bytes);
    assert_eq!(prepared.0.metadata().unwrap().nlink(), 0);
    drop(prepared);

    std::fs::create_dir(temp.path().join("instance")).unwrap();
    std::fs::write(temp.path().join("instance/stale"), b"preserve").unwrap();
    let mut v2 = bytes.clone();
    v2[13..17].copy_from_slice(&2_u32.to_le_bytes());
    for input in [
        bytes[..bytes.len() / 2].to_vec(),
        [bytes.as_slice(), bytes.as_slice()].concat(),
        v2,
    ] {
        std::fs::write(&source_path, input).unwrap();
        let error = root
            .receive(File::open(&source_path).unwrap(), None, None)
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert_eq!(
            std::fs::read(temp.path().join("instance/stale")).unwrap(),
            b"preserve"
        );
        assert!(!temp.path().join("instance.ro").exists());
        assert_eq!(std::fs::read_dir(temp.path()).unwrap().count(), 2);
    }

    // Staged stream whose initial subvolume is not named `instance.ro` is
    // refused with InvalidArgument before existing `instance` / `instance.ro`
    // entries are touched.
    let bad_name = build_test_send_stream(1, b"other.ro", uuid::Uuid::from_bytes([6; 16]), None);
    std::fs::create_dir(temp.path().join("snapshot")).unwrap();
    std::fs::write(temp.path().join("snapshot/rootfs.btrfs-send"), &bad_name).unwrap();
    std::fs::create_dir(temp.path().join("instance.ro")).unwrap();
    std::fs::write(temp.path().join("instance.ro/marker"), b"keep-instance-ro").unwrap();
    let wrong_name_err = root
        .receive_staged(None, None, Some(bad_name.len() as u64), None)
        .unwrap_err();
    assert_eq!(wrong_name_err.code(), tonic::Code::InvalidArgument);
    assert!(
        wrong_name_err.message().contains("instance.ro"),
        "expected subvolume name error, got: {}",
        wrong_name_err.message()
    );
    assert_eq!(
        std::fs::read(temp.path().join("instance/stale")).unwrap(),
        b"preserve"
    );
    assert_eq!(
        std::fs::read(temp.path().join("instance.ro/marker")).unwrap(),
        b"keep-instance-ro"
    );

    let error = ValidatedStream::prepare(
        &root.directory,
        &File::open(&source_path).unwrap(),
        None,
        None,
        None,
        std::time::Instant::now(),
    )
    .err()
    .unwrap();
    assert_eq!(
        error.into_status_and_rejection().0.code(),
        tonic::Code::DeadlineExceeded
    );
}

fn replace_destination(destination: &Path, link: bool) -> std::io::Result<PathBuf> {
    let original = destination.with_file_name("original");
    std::fs::rename(destination, &original)?;
    if link {
        let foreign = destination.with_file_name("foreign");
        std::fs::create_dir(&foreign)?;
        symlink(&foreign, destination)?;
    } else {
        std::fs::create_dir(destination)?;
    }
    Ok(original)
}

/// Unmounts on the host side reach a receiver that started while the mount
/// existed: an encrypted volume released during a receive must not stay busy
/// on the receiver's copy. Nothing the receiver mounts reaches the host, and
/// its `/tmp` is still the pinned destination.
#[test]
#[ignore = "requires root and an explicitly supplied disposable btrfs fixture directory"]
fn receiver_namespace_follows_host_unmounts_and_stays_contained() {
    use std::io::BufRead;

    let Some(fixture) = receive_fixture() else {
        return;
    };
    assert!(nix::unistd::geteuid().is_root());
    let temp = tempfile::tempdir_in(fixture).unwrap();
    let root = temp.path().canonicalize().unwrap();
    assert!(
        !root.starts_with("/tmp"),
        "the receiver's /tmp is its destination, so the fixture must live elsewhere"
    );
    // A shared parent, like node-manager's Bidirectional /space/cache.
    let shared = root.join("cache");
    let volume = shared.join("volume");
    let destination = root.join("destination");
    for dir in [&shared, &destination] {
        std::fs::create_dir(dir).unwrap();
    }
    std::fs::write(destination.join("pinned"), b"").unwrap();
    struct Unmount(Vec<PathBuf>);
    impl Drop for Unmount {
        fn drop(&mut self) {
            for path in self.0.iter().rev() {
                let _ = nix::mount::umount2(path, nix::mount::MntFlags::MNT_DETACH);
            }
        }
    }
    let mut mounts = Unmount(Vec::new());
    use nix::mount::{MsFlags, mount};
    mount(
        Some(&shared),
        &shared,
        None::<&str>,
        MsFlags::MS_BIND,
        None::<&str>,
    )
    .unwrap();
    mounts.0.push(shared.clone());
    mount(
        None::<&str>,
        &shared,
        None::<&str>,
        MsFlags::MS_SHARED,
        None::<&str>,
    )
    .unwrap();
    std::fs::create_dir(&volume).unwrap();
    mount(
        Some("tmpfs"),
        &volume,
        Some("tmpfs"),
        MsFlags::empty(),
        None::<&str>,
    )
    .unwrap();
    mounts.0.push(volume.clone());
    std::fs::write(volume.join("memory"), b"vmstate").unwrap();

    // The receiver reports what it sees, mounts a tmpfs of its own under the
    // shared parent, then waits for the host to drop the volume.
    let script = r#"
        test -e /tmp/pinned && echo pinned
        test -e "$1/memory" && echo volume
        mkdir -p "$2" && mount -t tmpfs receiver "$2" && echo mounted
        i=0
        while [ -e "$1/memory" ] && [ $i -lt 100 ]; do sleep 0.05; i=$((i+1)); done
        test -e "$1/memory" && echo still-mounted || echo unmounted
    "#;
    let leaked = shared.join("leaked");
    let mut command = std::process::Command::new("sh");
    command
        .args(["-c", script, "sh"])
        .arg(&volume)
        .arg(&leaked)
        .stdout(std::process::Stdio::piped());
    let destination_fd = trusted_paths::open_directory(&destination).unwrap();
    attach_destination_at_tmp(&mut command, &destination_fd).unwrap();
    let mut child = command.spawn().unwrap();
    let mut lines = std::io::BufReader::new(child.stdout.take().unwrap()).lines();
    let mut next = || lines.next().unwrap().unwrap();
    assert_eq!(next(), "pinned");
    assert_eq!(next(), "volume");
    assert_eq!(next(), "mounted");
    let host_mountinfo = std::fs::read_to_string("/proc/self/mountinfo").unwrap();
    assert!(
        !host_mountinfo.contains(&*leaked.to_string_lossy()),
        "the receiver's mount propagated to the host"
    );
    nix::mount::umount2(&volume, nix::mount::MntFlags::MNT_DETACH).unwrap();
    mounts.0.pop();
    assert_eq!(next(), "unmounted");
    assert!(child.wait().unwrap().success());
    drop(mounts);
}

#[cfg(target_os = "linux")]
#[test]
fn receive_streamed_refuses_to_overwrite_existing_instance_or_exchanged_scope() {
    use crate::service::btrfs_send_stream::ValidatingCommandFilter;

    // 1. Existing `instance` directory (e.g. a displaced canonical sandbox disk
    //    after canonical-root exchange) must be rejected without touching it.
    let temp = tempfile::tempdir().unwrap();
    let instance_dir = temp.path().join("instance");
    std::fs::create_dir(&instance_dir).unwrap();
    std::fs::write(instance_dir.join("marker"), b"keep-prior-canonical").unwrap();

    let root = ReceiveRoot::open(temp.path()).unwrap();
    let (_tx, rx) = tokio::sync::mpsc::channel(1);
    let mut filter = ValidatingCommandFilter::new();
    let receiver_failed = CancellationToken::new();
    let err = root
        .receive_streamed(
            &[],
            rx,
            &mut filter,
            std::time::Duration::from_secs(5),
            None,
            &receiver_failed,
        )
        .expect_err("receive_streamed must refuse existing instance");
    assert_eq!(err.code(), tonic::Code::FailedPrecondition);
    assert!(
        receiver_failed.is_cancelled(),
        "early target rejection must signal receiver_failed so pump stops immediately"
    );
    assert_eq!(
        std::fs::read(instance_dir.join("marker")).unwrap(),
        b"keep-prior-canonical",
        "existing instance must remain completely untouched"
    );

    // 2. Exchanged scope carrying `.canonical-restore-exchange.json` must also
    //    be rejected without modifying the directory.
    let exchanged = tempfile::tempdir().unwrap();
    let receipt = exchanged.path().join(".canonical-restore-exchange.json");
    std::fs::write(&receipt, b"{}").unwrap();
    let root = ReceiveRoot::open(exchanged.path()).unwrap();
    let (_tx, rx) = tokio::sync::mpsc::channel(1);
    let mut filter = ValidatingCommandFilter::new();
    let receiver_failed = CancellationToken::new();
    let err = root
        .receive_streamed(
            &[],
            rx,
            &mut filter,
            std::time::Duration::from_secs(5),
            None,
            &receiver_failed,
        )
        .expect_err("receive_streamed must refuse exchanged scope");
    assert_eq!(err.code(), tonic::Code::FailedPrecondition);
    assert!(receipt.exists());

    // 3. A fresh restore scope with `snapshot/` and `snapshots/` prepared by
    //    sbx-mgr (without `instance` or exchange receipt) must be accepted.
    let fresh = tempfile::tempdir().unwrap();
    std::fs::create_dir(fresh.path().join("snapshot")).unwrap();
    std::fs::create_dir(fresh.path().join("snapshots")).unwrap();
    let fresh_root = ReceiveRoot::open(fresh.path()).unwrap();
    fresh_root
        .ensure_fresh_restore_target()
        .expect("sbx-mgr prepared restore scope layout with snapshots/ must be accepted");
}

#[cfg(target_os = "linux")]
#[test]
fn publish_entry_noreplace_rolls_back_only_own_instance_on_sync_failure() {
    // 1. If renameat2 succeeds and directory sync_all subsequently fails, roll
    //    back the newly published `instance` so retries are not blocked.
    let temp = tempfile::tempdir().unwrap();
    std::fs::create_dir(temp.path().join("instance.ro")).unwrap();
    std::fs::write(temp.path().join("instance.ro/rootfs.ext4"), b"new").unwrap();
    let dir = trusted_paths::open_directory(temp.path()).unwrap();
    let err = publish_entry_noreplace(&dir, |_| Err(std::io::Error::other("sync io error")))
        .expect_err("sync failure must propagate");
    assert_ne!(err.code(), tonic::Code::Ok);
    assert!(
        !temp.path().join("instance").exists(),
        "instance created by this rename must be rolled back when sync fails"
    );
    assert!(!temp.path().join("instance.ro").exists());

    // 2. If `instance` already existed before publish, RENAME_NOREPLACE fails
    //    with FailedPrecondition and never removes the pre-existing `instance`.
    let existing = tempfile::tempdir().unwrap();
    std::fs::create_dir(existing.path().join("instance")).unwrap();
    std::fs::write(existing.path().join("instance/marker"), b"pre-existing").unwrap();
    std::fs::create_dir(existing.path().join("instance.ro")).unwrap();
    let dir = trusted_paths::open_directory(existing.path()).unwrap();
    let err = publish_entry_noreplace(&dir, |_| {
        panic!("sync_dir must not run when RENAME_NOREPLACE fails with EEXIST")
    })
    .expect_err("pre-existing instance must fail with FailedPrecondition");
    assert_eq!(err.code(), tonic::Code::FailedPrecondition);
    assert_eq!(
        std::fs::read(existing.path().join("instance/marker")).unwrap(),
        b"pre-existing",
        "pre-existing instance must remain untouched"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn prepare_error_carries_framing_rejection_reason_and_maps_status() {
    use crate::metrics::node_manager::BtrfsSendStreamRejection as Rejection;
    use crate::service::btrfs_send_stream::FramingError;

    let (status, reason) =
        PrepareError::Framing(FramingError::Parent { offset: 17 }).into_status_and_rejection();
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
    assert_eq!(reason, Some(Rejection::Parent));

    let (status, reason) =
        PrepareError::Framing(FramingError::CloneSource { offset: 42 }).into_status_and_rejection();
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
    assert_eq!(reason, Some(Rejection::CloneSource));

    let (status, reason) =
        PrepareError::Status(Status::cancelled("stopped")).into_status_and_rejection();
    assert_eq!(status.code(), tonic::Code::Cancelled);
    assert_eq!(reason, None);
}

#[cfg(target_os = "linux")]
fn btrfs_send_crc32c(bytes: &[u8]) -> u32 {
    let mut crc = 0_u32;
    for &byte in bytes {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            crc = if crc & 1 != 0 {
                (crc >> 1) ^ 0x82f6_3b78
            } else {
                crc >> 1
            };
        }
    }
    crc
}

#[cfg(target_os = "linux")]
fn build_test_send_stream(
    cmd: u16,
    subvol_name: &[u8],
    own_uuid: uuid::Uuid,
    parent_uuid: Option<uuid::Uuid>,
) -> Vec<u8> {
    let append_cmd = |out: &mut Vec<u8>, opcode: u16, attrs: &[(u16, &[u8])]| {
        let mut payload = Vec::new();
        for (attr, value) in attrs {
            payload.extend_from_slice(&attr.to_le_bytes());
            payload.extend_from_slice(
                &u16::try_from(value.len())
                    .expect("attribute length fits in u16")
                    .to_le_bytes(),
            );
            payload.extend_from_slice(value);
        }
        let mut hdr = [0u8; 10];
        hdr[0..4].copy_from_slice(
            &u32::try_from(payload.len())
                .expect("payload length fits in u32")
                .to_le_bytes(),
        );
        hdr[4..6].copy_from_slice(&opcode.to_le_bytes());
        let mut crc_input = Vec::with_capacity(hdr.len() + payload.len());
        crc_input.extend_from_slice(&hdr);
        crc_input.extend_from_slice(&payload);
        hdr[6..10].copy_from_slice(&btrfs_send_crc32c(&crc_input).to_le_bytes());
        out.extend_from_slice(&hdr);
        out.extend_from_slice(&payload);
    };

    let mut out = b"btrfs-stream\0".to_vec();
    out.extend_from_slice(&1u32.to_le_bytes());
    let mut attrs: Vec<(u16, &[u8])> = vec![(15, subvol_name), (1, own_uuid.as_bytes())];
    if let Some(ref parent) = parent_uuid {
        attrs.push((20, parent.as_bytes()));
    }
    append_cmd(&mut out, cmd, &attrs);
    append_cmd(&mut out, 21, &[]);
    out
}

#[cfg(target_os = "linux")]
#[test]
fn validate_stream_from_validates_salvaged_suffix_at_offset() {
    use std::io::Seek;

    use crate::service::btrfs_send_stream::FramingError;

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let bad_prefix = b"corrupt-prefix-before-salvaged-stream";
    let offset = bad_prefix.len() as u64;
    let own_uuid = uuid::Uuid::from_bytes([1; 16]);
    let parent_a = uuid::Uuid::from_bytes([2; 16]);
    let parent_b = uuid::Uuid::from_bytes([3; 16]);

    // 1. Bad prefix + valid suffix with trailing bytes after END must fail with
    //    DataAfterEnd (not BadMagic, which would happen if offset were ignored).
    let mut trailing = bad_prefix.to_vec();
    trailing.extend_from_slice(&build_test_send_stream(1, b"instance.ro", own_uuid, None));
    trailing.push(0x42);
    let trailing_file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(trailing_file.path(), &trailing).unwrap();
    let mut f = File::open(trailing_file.path()).unwrap();
    let err = validate_stream_from(&mut f, offset, None, None, None, deadline).unwrap_err();
    assert!(
        matches!(
            err,
            PrepareError::Framing(FramingError::DataAfterEnd { .. })
        ),
        "expected DataAfterEnd, got {err:?}"
    );
    let err_at_zero = validate_stream_from(&mut f, 0, None, None, None, deadline).unwrap_err();
    assert!(matches!(
        err_at_zero,
        PrepareError::Framing(FramingError::BadMagic)
    ));

    // 2. Bad prefix + valid incremental suffix naming parent_b when prepared for
    //    parent_a must fail with Parent (not BadMagic).
    let mut wrong_parent = bad_prefix.to_vec();
    wrong_parent.extend_from_slice(&build_test_send_stream(
        2,
        b"instance.ro",
        own_uuid,
        Some(parent_b),
    ));
    let wrong_parent_file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(wrong_parent_file.path(), &wrong_parent).unwrap();
    let mut f = File::open(wrong_parent_file.path()).unwrap();
    let err =
        validate_stream_from(&mut f, offset, Some(parent_a), None, None, deadline).unwrap_err();
    assert!(
        matches!(err, PrepareError::Framing(FramingError::Parent { .. })),
        "expected Parent, got {err:?}"
    );
    let err_at_zero =
        validate_stream_from(&mut f, 0, Some(parent_a), None, None, deadline).unwrap_err();
    assert!(matches!(
        err_at_zero,
        PrepareError::Framing(FramingError::BadMagic)
    ));

    // 3. Bad prefix + valid suffix naming the expected parent passes and rewinds
    //    to `offset` so the receiver reads the validated suffix.
    let mut valid = bad_prefix.to_vec();
    valid.extend_from_slice(&build_test_send_stream(
        2,
        b"instance.ro",
        own_uuid,
        Some(parent_a),
    ));
    let valid_file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(valid_file.path(), &valid).unwrap();
    let mut f = File::open(valid_file.path()).unwrap();
    validate_stream_from(&mut f, offset, Some(parent_a), None, None, deadline).unwrap();
    assert_eq!(f.stream_position().unwrap(), offset);
}

#[cfg(target_os = "linux")]
#[test]
fn find_complete_stream_within_returns_deadline_exceeded_on_expiry() {
    let own_uuid = uuid::Uuid::from_bytes([4; 16]);
    let valid = build_test_send_stream(1, b"instance.ro", own_uuid, None);
    let restarted = [&valid[..valid.len() / 2], valid.as_slice()].concat();
    let file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(file.path(), &restarted).unwrap();
    let f = File::open(file.path()).unwrap();

    // Expired budget must report DeadlineExceeded rather than Ok(None).
    let err = find_complete_stream_within(&f, None, None, std::time::Duration::ZERO).unwrap_err();
    assert_eq!(err.code(), tonic::Code::DeadlineExceeded);

    // Cancellation takes precedence over timeout and reports Cancelled.
    let cancel = CancellationToken::new();
    cancel.cancel();
    let err = find_complete_stream_within(&f, None, Some(&cancel), std::time::Duration::ZERO)
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::Cancelled);
}

#[cfg(target_os = "linux")]
#[test]
fn validate_stream_from_refuses_private_copy_larger_than_admitted_length() {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let own_uuid = uuid::Uuid::from_bytes([5; 16]);
    let stream = build_test_send_stream(1, b"instance.ro", own_uuid, None);
    let len = stream.len() as u64;
    let file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(file.path(), &stream).unwrap();
    let mut f = File::open(file.path()).unwrap();

    let err = validate_stream_from(&mut f, 0, None, Some(len - 1), None, deadline).unwrap_err();
    match err {
        PrepareError::Status(status) => assert_eq!(status.code(), tonic::Code::FailedPrecondition),
        other => panic!("expected FailedPrecondition status, got {other:?}"),
    }

    validate_stream_from(&mut f, 0, None, Some(len), None, deadline).unwrap();
}

#[cfg(target_os = "linux")]
#[test]
fn validate_stream_from_requires_instance_ro() {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let own_uuid = uuid::Uuid::from_bytes([6; 16]);
    let bad_name = build_test_send_stream(1, b"other.ro", own_uuid, None);
    let file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(file.path(), &bad_name).unwrap();
    let mut f = File::open(file.path()).unwrap();

    let err = validate_stream_from(&mut f, 0, None, None, None, deadline).unwrap_err();
    let (status, rejection) = err.into_status_and_rejection();
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
    assert!(
        status.message().contains("instance.ro"),
        "expected subvolume name error, got: {}",
        status.message()
    );
    assert_eq!(
        rejection,
        Some(crate::metrics::node_manager::BtrfsSendStreamRejection::Subvolume)
    );
}
