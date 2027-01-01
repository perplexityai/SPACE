use super::*;
use pplx_space_host_layout::identities::gids;
use std::{
    fs::Permissions,
    os::unix::fs::{PermissionsExt, symlink},
};

#[test]
fn runner_drops_privileges_without_procfs() {
    if !pplx_space_test_env::root_or_skip("chroot and drop contained runner privileges") {
        return;
    }
    const CHILD_ROOT: &str = "SPACE_TEST_CONTAINED_RUNNER_ROOT";
    if let Some(root) = std::env::var_os(CHILD_ROOT) {
        // The runner has already discarded host procfs and must release the
        // child before the child can mount its replacement.
        nix::unistd::chroot(Path::new(&root)).unwrap();
        nix::unistd::chdir("/").unwrap();
        assert!(!Path::new("/proc/self/oom_score_adj").exists());
        drop_privileges(10001, 10001).unwrap();
        assert_eq!(Uid::effective(), Uid::from_raw(10001));
        assert_eq!(Gid::effective(), Gid::from_raw(10001));
        return;
    }

    let root = tempfile::tempdir().unwrap();
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "contained_launcher::linux::tests::runner_drops_privileges_without_procfs",
            "--nocapture",
        ])
        .env(CHILD_ROOT, root.path())
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
}

#[test]
fn registration_uses_the_sidecar_directory_contract() {
    assert_eq!(Uid::effective(), Uid::from_raw(0), "requires root fixture");
    let scratch = tempfile::tempdir().unwrap();
    let run = scratch.path().join("sandbox");
    std::fs::create_dir(&run).unwrap();
    for owner in [0, 10001] {
        nix::unistd::chown(
            &run,
            Some(Uid::from_raw(owner)),
            Some(Gid::from_raw(gids::SPACE_SIDECARCLIENTS)),
        )
        .unwrap();
        std::fs::set_permissions(&run, std::fs::Permissions::from_mode(0o2770)).unwrap();
        // PrepareSandbox uses root ownership; sidecar launch uses the slot UID.
        open_registration_directory(&run, 10001).unwrap();
    }
    for (owner, group, mode) in [
        (10002, gids::SPACE_SIDECARCLIENTS, 0o2770),
        (0, 10002, 0o2770),
        (0, gids::SPACE_SIDECARCLIENTS, 0o2777),
    ] {
        nix::unistd::chown(&run, Some(Uid::from_raw(owner)), Some(Gid::from_raw(group))).unwrap();
        std::fs::set_permissions(&run, std::fs::Permissions::from_mode(mode)).unwrap();
        open_registration_directory(&run, 10001).unwrap_err();
    }
    std::fs::remove_dir(&run).unwrap();
    symlink(scratch.path(), &run).unwrap();
    open_registration_directory(&run, 10001).unwrap_err();
}

#[test]
fn output_pipe_requires_its_mount_and_never_blocks() {
    use std::io::Read as _;
    use std::os::unix::fs::FileTypeExt as _;
    assert_eq!(Uid::effective(), Uid::from_raw(0), "requires root fixture");
    let scratch = tempfile::tempdir().unwrap();
    let pipes = scratch
        .path()
        .join(pplx_space_host_layout::paths::CLOUD_HYPERVISOR_PIPE_DIR);
    std::fs::create_dir(&pipes).unwrap();
    let root = File::open(scratch.path()).unwrap();
    let name = std::ffi::OsStr::new("console.fifo");
    // A plain directory, as the sandbox could leave, is not the mount.
    assert!(matches!(
        open_runtime_pipe(&root, name),
        Err(Error::Invalid(_))
    ));
    nix::mount::mount(
        Some("tmpfs"),
        &pipes,
        Some("tmpfs"),
        nix::mount::MsFlags::empty(),
        Some("mode=0750,uid=10001,gid=10001"),
    )
    .unwrap();
    // A name the sandbox planted first is refused, never reused.
    nix::unistd::mkfifo(&pipes.join(name), Mode::from_bits_truncate(0o600)).unwrap();
    open_runtime_pipe(&root, name).unwrap_err();
    std::fs::remove_file(pipes.join(name)).unwrap();
    let mut output = open_runtime_pipe(&root, name).unwrap();
    let metadata = std::fs::symlink_metadata(pipes.join(name)).unwrap();
    assert!(metadata.file_type().is_fifo());
    let reader = pplx_space_host_layout::identities::groups::SPACE_SBXMGR.gid;
    assert_eq!((metadata.uid(), metadata.gid()), (0, reader));
    assert_eq!(metadata.mode() & 0o777, 0o640);
    let mut drained = File::options()
        .read(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(pipes.join(name))
        .unwrap();
    // Without a reader draining it, a full pipe refuses writes immediately.
    let full = (0..4096)
        .map(|_| output.write(&[b'.'; 1024]))
        .find_map(Result::err)
        .unwrap();
    assert_eq!(full.kind(), std::io::ErrorKind::WouldBlock);
    // Draining the pipe frees capacity. Drain it all: a buffer frees only once
    // empty, and a page may be larger than 4 KiB.
    let drain = drained.read_to_end(&mut Vec::new()).unwrap_err();
    assert_eq!(drain.kind(), std::io::ErrorKind::WouldBlock);
    output.write_all(b"after drain").unwrap();
    drop((output, drained, root));
    // Lazily: a child another test forks holds these descriptors until it execs.
    nix::mount::umount2(&pipes, nix::mount::MntFlags::MNT_DETACH).unwrap();
}

#[test]
fn output_never_writes_a_preexisting_or_replaced_inode() {
    assert_eq!(Uid::effective(), Uid::from_raw(0), "requires root fixture");
    let scratch = tempfile::tempdir().unwrap();
    let original = scratch.path().join("source");
    std::fs::write(&original, b"authenticated source").unwrap();
    std::fs::set_permissions(&original, Permissions::from_mode(0o600)).unwrap();
    let jail = scratch.path().join("root");
    std::fs::create_dir(&jail).unwrap();
    nix::unistd::chown(
        &jail,
        Some(Uid::from_raw(10001)),
        Some(Gid::from_raw(10001)),
    )
    .unwrap();
    let output = jail.join("console.log");
    for replacement in ["hardlink", "symlink", "fifo", "tenant-file"] {
        match replacement {
            "hardlink" => std::fs::hard_link(&original, &output).unwrap(),
            "symlink" => symlink(&original, &output).unwrap(),
            "fifo" => nix::unistd::mkfifo(&output, Mode::from_bits_truncate(0o600)).unwrap(),
            "tenant-file" => {
                std::fs::write(&output, b"untrusted").unwrap();
                nix::unistd::chown(
                    &output,
                    Some(Uid::from_raw(10001)),
                    Some(Gid::from_raw(10001)),
                )
                .unwrap();
            }
            _ => unreachable!(),
        }
        let mut log = open_runtime_output(&output).unwrap();
        let metadata = log.metadata().unwrap();
        assert_eq!(metadata.uid(), 0);
        assert_eq!(metadata.mode() & 0o777, 0o600);
        assert_ne!(metadata.ino(), std::fs::metadata(&original).unwrap().ino());
        // Replace the published name too: subsequent writes still use our inode.
        let moved = jail.join("moved.log");
        std::fs::rename(&output, &moved).unwrap();
        std::fs::hard_link(&original, &output).unwrap();
        log.write_all(b"console").unwrap();
        assert_eq!(std::fs::read(&original).unwrap(), b"authenticated source");
        assert_eq!(std::fs::read(&moved).unwrap(), b"console");
        std::fs::remove_file(&output).unwrap();
        std::fs::remove_file(moved).unwrap();
    }
}

#[test]
fn stdin_uses_the_pinned_private_device_directory() {
    use std::io::Read;
    assert_eq!(Uid::effective(), Uid::from_raw(0), "requires root fixture");
    let scratch = tempfile::tempdir().unwrap();
    let path = scratch.path().join("dev");
    std::fs::create_dir(&path).unwrap();
    mknod(
        &path.join("null"),
        SFlag::S_IFCHR,
        Mode::from_bits_truncate(0o600),
        makedev(1, 3),
    )
    .unwrap();
    let pinned = File::open(&path).unwrap();
    std::fs::rename(&path, scratch.path().join("moved")).unwrap();
    std::fs::create_dir(&path).unwrap();
    std::fs::write(path.join("null"), b"replacement").unwrap();
    let mut null = open_private_null(&pinned).unwrap();
    assert_eq!(null.metadata().unwrap().rdev(), makedev(1, 3));
    assert_eq!(null.read(&mut [0; 1]).unwrap(), 0);
}
