use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use super::*;
use crate::service::artifact_fs::{self, btrfs};

fn refuse_if_booted_from(
    booted: Option<FileIdentity>,
    snapshot_dir: &Path,
) -> Result<Option<CheckedSnapshot>, Status> {
    let booted = match booted {
        None => JailRootfs::Absent,
        Some(id) => JailRootfs::Resolved(BootedFiles::File(id)),
    };
    refuse_if_booted_for(booted, snapshot_dir)
}

const SANDBOX: &str = "0193d1f4-6a2b-7c3d-8e4f-5a6b7c8d9e0f";
const ATTEMPT: &str = "0193d1f4-6a2b-7c3d-8e4f-000000000001";
const MIB: usize = 1 << 20;

/// A disposable sandbox directory on real btrfs: `instance/` holds E0 and
/// `snapshots/` is ready for the clone. `None` unless opted in.
struct Fixture {
    _temp: tempfile::TempDir,
    root: PathBuf,
    sandbox: File,
    disk: AttemptDisk,
}

impl Fixture {
    fn new() -> Option<Self> {
        // CI includes ignored tests; host mutation still requires explicit opt-in.
        let Some(root) = std::env::var_os("SPACE_NODEMGR_TEST_BTRFS_DIR") else {
            eprintln!(
                "not opted in: set SPACE_NODEMGR_TEST_BTRFS_DIR to a disposable btrfs directory"
            );
            return None;
        };
        assert!(nix::unistd::geteuid().is_root());
        let temp = tempfile::tempdir_in(root).unwrap();
        let root = temp.path().canonicalize().unwrap();
        let sandbox = trusted_paths::open_directory(&root).unwrap();
        btrfs::create(&sandbox, "instance".as_ref()).unwrap();
        std::fs::write(root.join("instance/rootfs.ext4"), vec![b'0'; MIB]).unwrap();
        std::fs::create_dir(root.join("snapshots")).unwrap();
        let disk = AttemptDisk::parse(SANDBOX, ATTEMPT).unwrap();
        Some(Self {
            _temp: temp,
            root,
            sandbox,
            disk,
        })
    }

    fn snapshots(&self) -> File {
        trusted_paths::open_directory(&self.root.join("snapshots")).unwrap()
    }

    fn instance(&self) -> File {
        trusted_paths::open_directory(&self.root.join("instance")).unwrap()
    }

    fn clone_path(&self) -> PathBuf {
        self.root.join("snapshots").join(self.disk.snapshot_name())
    }

    /// What sbx-mgr's CreateBtrfsSnapshot{writable} makes.
    fn make_clone(&self, readonly: bool) -> File {
        let name = self.disk.snapshot_name();
        btrfs::snapshot(&self.instance(), &self.snapshots(), name.as_ref(), readonly).unwrap();
        trusted_paths::open_directory(&self.clone_path()).unwrap()
    }

    /// Bind the clone's rootfs where the jail would, and return its identity.
    fn boot(&self, clone: &File) -> (PathBuf, Option<FileIdentity>) {
        let rootfs = trusted_paths::open_regular_file(clone, ROOTFS.as_ref()).unwrap();
        let target =
            trusted_paths::open_bind_target(&self.sandbox, "jail-rootfs".as_ref()).unwrap();
        trusted_paths::bind_pinned_files(&rootfs, &target).unwrap();
        (
            self.root.join("jail-rootfs"),
            file_identity(&self.sandbox, "jail-rootfs").unwrap(),
        )
    }

    fn remove_subvolumes(&self) {
        let snapshots = self.snapshots();
        for name in artifact_fs::entries(&snapshots).unwrap() {
            artifact_fs::remove_at(&snapshots, &name).unwrap();
        }
        artifact_fs::remove_at(&self.sandbox, "instance".as_ref()).unwrap();
    }
}

fn first_byte(path: &Path) -> u8 {
    let mut byte = [0];
    File::open(path).unwrap().read_exact(&mut byte).unwrap();
    byte[0]
}

fn code<T: std::fmt::Debug>(result: Result<T, Status>) -> tonic::Code {
    result.unwrap_err().code()
}

#[test]
#[ignore = "requires root and an explicitly supplied disposable btrfs fixture directory"]
fn a_booted_clone_commits_into_instance_with_its_open_writers_and_retries_cleanly() {
    let Some(fx) = Fixture::new() else { return };
    let disk = &fx.disk;
    assert_eq!(
        launch_source::inspect(&fx.sandbox, disk).unwrap(),
        AttemptDiskState::Absent
    );
    assert_eq!(
        code(commit_in(&fx.sandbox, disk, None)),
        tonic::Code::NotFound
    );

    let clone = fx.make_clone(false);
    launch_source::open_pending_clone(&fx.sandbox, disk).unwrap();
    assert_eq!(
        launch_source::inspect(&fx.sandbox, disk).unwrap(),
        AttemptDiskState::Pending
    );
    let (jail, booted) = fx.boot(&clone);

    // Only the VM that boots from this clone can publish it.
    let instance_rootfs = file_identity(&fx.instance(), ROOTFS).unwrap();
    for wrong in [None, instance_rootfs] {
        assert_eq!(
            code(commit_in(&fx.sandbox, disk, wrong)),
            tonic::Code::FailedPrecondition
        );
    }
    assert_eq!(
        launch_source::inspect(&fx.sandbox, disk).unwrap(),
        AttemptDiskState::Pending
    );
    // Deleting the clone under the running VM is refused; other snapshots aren't affected.
    assert_eq!(
        code(refuse_if_booted_from(booted, &fx.clone_path())),
        tonic::Code::FailedPrecondition
    );
    refuse_if_booted_from(booted, &fx.root.join("instance")).unwrap();
    refuse_if_booted_from(None, &fx.clone_path()).unwrap();
    // A delete goes only through the snapshot the booted check examined.
    let spare = fx.root.join("snapshots/spare");
    let moved = fx.root.join("snapshots/moved");
    btrfs::snapshot(&fx.instance(), &fx.snapshots(), "spare".as_ref(), false).unwrap();
    let checked = refuse_if_booted_from(booted, &spare).unwrap().unwrap();
    std::fs::rename(&spare, &moved).unwrap();
    btrfs::snapshot(&fx.instance(), &fx.snapshots(), "spare".as_ref(), false).unwrap();
    for path in [spare.clone(), spare.join(ROOTFS)] {
        assert_eq!(code(remove_checked(&checked, &path)), tonic::Code::Aborted);
    }
    assert!(spare.join(ROOTFS).exists());
    artifact_fs::remove_at(&fx.snapshots(), "spare".as_ref()).unwrap();
    std::fs::rename(&moved, &spare).unwrap();
    assert!(remove_checked(&checked, &spare.join(ROOTFS)).unwrap());
    assert!(remove_checked(&checked, &spare).unwrap());
    assert!(!spare.exists());
    // Absent when checked: a snapshot moved in afterwards isn't deleted.
    let absent = refuse_if_booted_from(booted, &spare).unwrap().unwrap();
    btrfs::snapshot(&fx.instance(), &fx.snapshots(), "spare".as_ref(), false).unwrap();
    assert!(!remove_checked(&absent, &spare).unwrap());
    assert!(spare.join(ROOTFS).exists());
    artifact_fs::remove_at(&fx.snapshots(), "spare".as_ref()).unwrap();
    // A launch retry adopts the resident VM only when it runs on this clone.
    resident_boots_from(&fx.sandbox, disk, booted).unwrap();
    for wrong in [None, instance_rootfs] {
        assert_eq!(
            code(resident_boots_from(&fx.sandbox, disk, wrong)),
            tonic::Code::FailedPrecondition
        );
    }
    let other = AttemptDisk::parse(SANDBOX, "0193d1f4-6a2b-7c3d-8e4f-000000000002").unwrap();
    assert_eq!(
        code(resident_boots_from(&fx.sandbox, &other, booted)),
        tonic::Code::FailedPrecondition
    );

    // Writers opened before the commit: the jail bind, an fd and a loop device.
    let mut writer = std::fs::OpenOptions::new().write(true).open(&jail).unwrap();
    let loop_device = String::from_utf8(
        std::process::Command::new("losetup")
            .args(["-f", "--show"])
            .arg(fx.clone_path().join(ROOTFS))
            .output()
            .unwrap()
            .stdout,
    )
    .unwrap()
    .trim()
    .to_string();
    assert!(loop_device.starts_with("/dev/loop"), "{loop_device}");

    assert!(!commit_in(&fx.sandbox, disk, booted).unwrap());
    assert_eq!(
        launch_source::inspect(&fx.sandbox, disk).unwrap(),
        AttemptDiskState::Committed
    );

    writer.write_all(b"1").unwrap();
    writer.sync_all().unwrap();
    let mut device = std::fs::OpenOptions::new()
        .write(true)
        .open(&loop_device)
        .unwrap();
    device.seek(SeekFrom::Start(MIB as u64 - 1)).unwrap();
    device.write_all(b"1").unwrap();
    device.sync_all().unwrap();
    drop(device);
    let published = fx.root.join("instance").join(ROOTFS);
    assert_eq!(first_byte(&published), b'1');
    let bytes = std::fs::read(&published).unwrap();
    assert_eq!(bytes[MIB - 1], b'1');
    assert_eq!(file_identity(&fx.instance(), ROOTFS).unwrap(), booted);

    // E0 is intact under the clone's name and sealed against writes.
    let displaced = trusted_paths::open_directory(&fx.clone_path()).unwrap();
    // A torn read sees one subvolume under both names; inspect retries it.
    assert!(launch_source::same_subvolume(&fx.instance(), &clone).unwrap());
    assert!(!launch_source::same_subvolume(&fx.instance(), &displaced).unwrap());
    assert!(btrfs::is_readonly(&displaced).unwrap());
    assert!(
        std::fs::read(fx.clone_path().join(ROOTFS))
            .unwrap()
            .iter()
            .all(|b| *b == b'0')
    );
    // A committed attempt can't be launched again from the displaced E0.
    assert_eq!(
        code(launch_source::open_pending_clone(&fx.sandbox, disk)),
        tonic::Code::FailedPrecondition
    );
    // A retry, even from a node-mgr that lost track of the VM, confirms.
    assert!(commit_in(&fx.sandbox, disk, booted).unwrap());
    assert!(commit_in(&fx.sandbox, disk, None).unwrap());
    resident_boots_from(&fx.sandbox, disk, booted).unwrap();
    // A retry isn't confirmed for a VM running on anything but instance/.
    let displaced = trusted_paths::open_directory(&fx.clone_path()).unwrap();
    let elsewhere = file_identity(&displaced, ROOTFS).unwrap();
    assert_eq!(
        code(commit_in(&fx.sandbox, disk, elsewhere)),
        tonic::Code::FailedPrecondition
    );
    // The displaced E0 isn't running, so sbx-mgr may delete it.
    refuse_if_booted_from(booted, &fx.clone_path()).unwrap();

    assert!(
        std::process::Command::new("losetup")
            .args(["-d", &loop_device])
            .status()
            .unwrap()
            .success()
    );
    drop(writer);
    unmount(&jail);
    fx.remove_subvolumes();
}

#[test]
#[ignore = "requires root and an explicitly supplied disposable btrfs fixture directory"]
fn a_commit_interrupted_after_the_exchange_seals_on_retry() {
    let Some(fx) = Fixture::new() else { return };
    let clone = fx.make_clone(false);
    let (jail, _booted) = fx.boot(&clone);
    rustix::fs::renameat_with(
        fx.snapshots(),
        OsStr::new(&fx.disk.snapshot_name()),
        &fx.sandbox,
        "instance",
        rustix::fs::RenameFlags::EXCHANGE,
    )
    .unwrap();
    let displaced = trusted_paths::open_directory(&fx.clone_path()).unwrap();
    assert!(!btrfs::is_readonly(&displaced).unwrap());
    // The restarted node-mgr may not see the VM, which doesn't matter once exchanged.
    assert!(commit_in(&fx.sandbox, &fx.disk, None).unwrap());
    assert!(btrfs::is_readonly(&displaced).unwrap());
    unmount(&jail);
    fx.remove_subvolumes();
}

#[test]
#[ignore = "requires root and an explicitly supplied disposable btrfs fixture directory"]
fn an_exchange_that_publishes_a_replaced_name_is_reverted_only_when_instance_is_known() {
    let Some(fx) = Fixture::new() else { return };
    let (name, snapshots, instance) = (fx.disk.snapshot_name(), fx.snapshots(), fx.instance());
    let clone = fx.make_clone(false);
    // A peer replaces the validated clone's name before the exchange.
    std::fs::rename(fx.clone_path(), fx.root.join("snapshots/moved")).unwrap();
    btrfs::create(&snapshots, name.as_ref()).unwrap();
    let held = |dir: &str, name: &str| {
        let parent = trusted_paths::open_directory(&fx.root.join(dir)).unwrap();
        artifact_fs::directory(&parent, name.as_ref()).unwrap()
    };
    let replacement = held("snapshots", &name);
    let result = exchange_published(&fx.sandbox, &snapshots, &name, &instance, &clone);
    assert_eq!(code(result), tonic::Code::Aborted);
    assert!(launch_source::same_subvolume(&fx.instance(), &instance).unwrap());
    assert!(launch_source::same_subvolume(&held("snapshots", &name), &replacement).unwrap());
    // Unless the name then holds the validated instance/, nothing is reverted.
    let unknown = held("snapshots", "moved");
    let result = exchange_published(&fx.sandbox, &snapshots, &name, &unknown, &clone);
    assert_eq!(code(result), tonic::Code::Internal);
    assert!(launch_source::same_subvolume(&fx.instance(), &replacement).unwrap());
    assert!(launch_source::same_subvolume(&held("snapshots", &name), &instance).unwrap());
    fx.remove_subvolumes();
}

#[test]
#[ignore = "requires root and an explicitly supplied disposable btrfs fixture directory"]
fn clones_that_cant_boot_safely_are_refused_and_leave_instance_alone() {
    let Some(fx) = Fixture::new() else { return };
    let disk = &fx.disk;
    let refused = |fx: &Fixture| {
        assert_eq!(
            code(launch_source::open_pending_clone(&fx.sandbox, &fx.disk)),
            tonic::Code::FailedPrecondition
        );
        assert!(
            std::fs::read(fx.root.join("instance").join(ROOTFS))
                .unwrap()
                .iter()
                .all(|b| *b == b'0')
        );
    };

    // Read-only.
    fx.make_clone(true);
    refused(&fx);
    artifact_fs::remove_at(&fx.snapshots(), disk.snapshot_name().as_ref()).unwrap();

    // Encrypted: either the LUKS COW or the plaintext pool COW.
    for cow in launch_source::ENCRYPTED_DISK_FILES {
        fx.make_clone(false);
        std::fs::write(fx.clone_path().join(cow), b"cow").unwrap();
        refused(&fx);
        artifact_fs::remove_at(&fx.snapshots(), disk.snapshot_name().as_ref()).unwrap();
    }

    // No rootfs.
    fx.make_clone(false);
    std::fs::remove_file(fx.clone_path().join(ROOTFS)).unwrap();
    refused(&fx);
    artifact_fs::remove_at(&fx.snapshots(), disk.snapshot_name().as_ref()).unwrap();

    // Stale: the clone predates a restore that replaced instance/.
    fx.make_clone(false);
    std::fs::rename(fx.root.join("instance"), fx.root.join("restored-from")).unwrap();
    let restored_from = trusted_paths::open_directory(&fx.root.join("restored-from")).unwrap();
    btrfs::snapshot(&restored_from, &fx.sandbox, "instance".as_ref(), false).unwrap();
    refused(&fx);
    assert_eq!(
        code(launch_source::inspect(&fx.sandbox, disk)),
        tonic::Code::FailedPrecondition
    );
    assert_eq!(
        code(commit_in(&fx.sandbox, disk, None)),
        tonic::Code::FailedPrecondition
    );
    artifact_fs::remove_at(&fx.sandbox, "restored-from".as_ref()).unwrap();

    // Planted: an unrelated subvolume under the clone's name.
    artifact_fs::remove_at(&fx.snapshots(), disk.snapshot_name().as_ref()).unwrap();
    btrfs::create(&fx.snapshots(), disk.snapshot_name().as_ref()).unwrap();
    std::fs::write(fx.clone_path().join(ROOTFS), b"planted").unwrap();
    refused(&fx);
    fx.remove_subvolumes();
}

/// Descriptors this process holds on anything below `root` (the fixture
/// itself keeps `root` open).
fn open_under(root: &Path) -> Vec<PathBuf> {
    std::fs::read_dir("/proc/self/fd")
        .unwrap()
        .filter_map(|entry| std::fs::read_link(entry.ok()?.path()).ok())
        .filter(|target| target.starts_with(root) && target != root)
        .collect()
}

fn mounted_at(path: &Path) -> bool {
    let path = path.to_str().unwrap();
    std::fs::read_to_string("/proc/self/mountinfo")
        .unwrap()
        .lines()
        .any(|line| line.split(' ').nth(4) == Some(path))
}

#[test]
#[ignore = "requires root and an explicitly supplied disposable btrfs fixture directory"]
fn a_refused_clone_leaves_the_jail_without_a_target_mount_or_descriptor() {
    let Some(fx) = Fixture::new() else { return };
    let jail = fx.root.join("jail");
    std::fs::create_dir(&jail).unwrap();
    let target = jail.join("rootfs.ext4");
    let bind = || {
        launch_source::bind_rootfs(
            || launch_source::open_clone_rootfs_in(&fx.sandbox, &fx.disk),
            &jail,
        )
    };

    // Missing, then planted: refused before the jail is opened.
    for (plant, refusal) in [
        (false, tonic::Code::NotFound),
        (true, tonic::Code::FailedPrecondition),
    ] {
        if plant {
            btrfs::create(&fx.snapshots(), fx.disk.snapshot_name().as_ref()).unwrap();
            std::fs::write(fx.clone_path().join(ROOTFS), b"planted").unwrap();
        }
        assert_eq!(code(bind()), refusal);
        assert_eq!(std::fs::read_dir(&jail).unwrap().count(), 0);
        assert!(!mounted_at(&target));
        assert_eq!(open_under(&fx.root), Vec::<PathBuf>::new());
    }
    artifact_fs::remove_at(&fx.snapshots(), fx.disk.snapshot_name().as_ref()).unwrap();

    // Control: a pending clone binds, and the same checks see it.
    fx.make_clone(false);
    bind().unwrap();
    assert!(mounted_at(&target));
    assert!(crate::service::cleanup_helpers::unmount_if_present(&target).unwrap());
    assert!(!mounted_at(&target));
    std::fs::remove_file(&target).unwrap();
    assert_eq!(open_under(&fx.root), Vec::<PathBuf>::new());
    fx.remove_subvolumes();
}

#[tokio::test]
async fn a_commit_is_refused_as_busy_while_other_artifact_work_holds_the_sandbox() {
    let service = crate::service::tests::service_tests::service_for_unit_tests().await;
    let held = service.lock_sandbox_artifacts(SANDBOX).await.unwrap();
    let mut request = Request::new(CommitAttemptDiskRequest {
        sandbox_id: SANDBOX.into(),
        attempt_id: ATTEMPT.into(),
        execution_fence: None,
    });
    request
        .extensions_mut()
        .insert(pplx_space_uds_peer_auth::PeerIdentity::new(0, 0, None));
    // A concurrent commit or snapshot deletion holds this same lock.
    let error = service.commit_attempt_disk(request).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::Unavailable, "{error}");
    assert!(
        error.message().contains(
            pplx_space_rpc_contracts::artifact_backup_signals::NODE_MANAGER_SANDBOX_BUSY_MARKER
        ),
        "{error}"
    );
    drop(held);
    drop(
        service
            .pool
            .try_claim_sandbox_mutation(SANDBOX)
            .expect("a refused commit retained a sandbox claim"),
    );
}

#[test]
#[ignore = "requires root and an explicitly supplied disposable btrfs fixture directory"]
fn a_pending_clone_is_never_captured_restored_or_joined_by_a_second_trial() {
    let Some(fx) = Fixture::new() else { return };
    let name = fx.disk.snapshot_name();
    let clone = fx.make_clone(false);
    let (jail, booted) = fx.boot(&clone);
    let booted = booted.unwrap();
    assert_eq!(
        code(refuse_resident_trial_in(&fx.sandbox, booted)),
        tonic::Code::FailedPrecondition
    );
    let instance_rootfs = file_identity(&fx.instance(), ROOTFS).unwrap().unwrap();
    refuse_resident_trial_in(&fx.sandbox, instance_rootfs).unwrap();
    assert_eq!(
        code(refuse_restore_of_trial_clone(&name)),
        tonic::Code::FailedPrecondition
    );
    refuse_restore_of_trial_clone("d-operation-other").unwrap();
    let snapshots = fx.root.join(SNAPSHOTS);
    let snapshots_dir = File::open(&snapshots).unwrap();
    assert_eq!(
        code(launch_source::refuse_trial_clones_except(
            &snapshots_dir,
            None
        )),
        tonic::Code::FailedPrecondition
    );

    let other = AttemptDisk::parse(SANDBOX, "0193d1f4-6a2b-7c3d-8e4f-000000000002").unwrap();
    assert_eq!(
        code(launch_source::refuse_other_trial_clones(
            &fx.sandbox,
            &other
        )),
        tonic::Code::FailedPrecondition
    );
    launch_source::refuse_other_trial_clones(&fx.sandbox, &fx.disk).unwrap();
    launch_source::open_clone_rootfs_in(&fx.sandbox, &fx.disk).unwrap();
    // A second trial boots neither disk, since the config is the first's.
    let second = other.snapshot_name();
    btrfs::snapshot(&fx.instance(), &fx.snapshots(), second.as_ref(), false).unwrap();
    for disk in [&fx.disk, &other] {
        let refused = launch_source::open_clone_rootfs_in(&fx.sandbox, disk);
        assert_eq!(code(refused), tonic::Code::FailedPrecondition);
    }
    artifact_fs::remove_at(&fx.snapshots(), second.as_ref()).unwrap();
    launch_source::prepare_pinned_clone_in(&fx.sandbox, &fx.disk, 4242).unwrap();
    let owner =
        |path: &Path| std::os::unix::fs::MetadataExt::uid(&std::fs::metadata(path).unwrap());
    assert_eq!(owner(&fx.clone_path()), 4242);
    assert_eq!(owner(&fx.clone_path().join(ROOTFS)), 4242);
    assert_ne!(owner(&fx.root.join("instance").join(ROOTFS)), 4242);

    // Once committed, the sealed displaced copy blocks neither the next
    // attempt nor an ordinary preparation, but a restore from it would still
    // read as this attempt's commit. The VM's disk is instance/'s.
    assert!(!commit_in(&fx.sandbox, &fx.disk, Some(booted)).unwrap());
    refuse_resident_trial_in(&fx.sandbox, booted).unwrap();
    assert_eq!(
        code(refuse_restore_of_trial_clone(&name)),
        tonic::Code::FailedPrecondition
    );
    launch_source::refuse_trial_clones_except(&snapshots_dir, None).unwrap();
    launch_source::refuse_other_trial_clones(&fx.sandbox, &other).unwrap();
    unmount(&jail);
    fx.remove_subvolumes();
}

#[test]
fn a_cache_delete_inside_a_snapshot_checks_that_snapshot() {
    let snapshots = Path::new("/c/s/snapshots");
    let clone = snapshots.join("d-operation-attempt-x");
    assert_eq!(
        booted_candidate(snapshots, &clone.join(ROOTFS)).as_deref(),
        Some(clone.as_path())
    );
    assert_eq!(
        booted_candidate(snapshots, &clone).as_deref(),
        Some(clone.as_path())
    );
    assert_eq!(booted_candidate(snapshots, snapshots), None);
    assert_eq!(
        booted_candidate(snapshots, Path::new("/c/s/snapshot")),
        None
    );
}

/// Detach the jail's rootfs bind through the portable helper, so this module
/// compiles where `nix::mount::umount` doesn't exist.
fn unmount(jail: &Path) {
    assert!(crate::service::cleanup_helpers::unmount_existing_path(jail).unwrap());
}

/// A lookup that fails with something other than ENOENT; ENOTDIR stands in
/// for EIO, which `Path::exists` would also have read as "absent".
fn failing_lookup(temp: &tempfile::TempDir) -> PathBuf {
    let file = temp.path().join("not-a-directory");
    std::fs::write(&file, "").unwrap();
    file.join("jail")
}

#[test]
fn a_failed_jail_lookup_keeps_the_snapshot() {
    let temp = tempfile::tempdir().unwrap();
    let snapshot = temp.path().join("snapshot");
    std::fs::create_dir(&snapshot).unwrap();
    std::fs::write(snapshot.join(ROOTFS), "disk").unwrap();
    let delete = |path: &Path| Ok(std::fs::remove_dir_all(path).is_ok());

    let refused = delete_unless_booted(&failing_lookup(&temp), &snapshot, |_| {
        unreachable!("a failed lookup never deletes")
    });
    assert!(refused.is_err(), "{refused:?}");
    booted_files_at(&failing_lookup(&temp)).unwrap_err();
    assert_eq!(std::fs::read(snapshot.join(ROOTFS)).unwrap(), b"disk");

    // A confirmed absence means no VM, so the delete goes ahead.
    let absent = temp.path().join("no-jail");
    assert_eq!(booted_files_at(&absent).unwrap(), None);
    assert!(delete_unless_booted(&absent, &snapshot, delete).unwrap());
    assert!(!snapshot.exists());
    assert!(!delete_unless_booted(&absent, &snapshot, delete).unwrap());
}

#[test]
fn a_vm_booted_from_instance_is_captured_without_reading_snapshots() {
    let temp = tempfile::tempdir().unwrap();
    std::fs::create_dir(temp.path().join("instance")).unwrap();
    std::fs::write(temp.path().join("instance").join(ROOTFS), "disk").unwrap();
    std::fs::write(temp.path().join("other.ext4"), "disk").unwrap();
    // ENOTDIR stands in for an unreadable snapshots/.
    std::fs::write(temp.path().join(SNAPSHOTS), "").unwrap();
    let sandbox = File::open(temp.path()).unwrap();
    let instance = File::open(temp.path().join("instance")).unwrap();
    let booted = file_identity(&instance, ROOTFS).unwrap().unwrap();
    refuse_resident_trial_in(&sandbox, booted).unwrap();
    // Any other disk still needs snapshots/, so the failed lookup refuses.
    let other = file_identity(&sandbox, "other.ext4").unwrap().unwrap();
    refuse_resident_trial_in(&sandbox, other).unwrap_err();
    // A failed jail lookup still refuses the capture before any shortcut.
    refuse_resident_trial_at(&failing_lookup(&temp), temp.path()).unwrap_err();
}

#[test]
fn non_btrfs_and_ambiguous_names_stay_fail_closed_when_backing_lookup_fails() {
    use std::os::unix::ffi::OsStrExt;

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let (jail, snapshots) = (root.join("jail"), root.join(SNAPSHOTS));
    std::fs::create_dir(&jail).unwrap();
    std::fs::create_dir(&snapshots).unwrap();
    std::fs::write(jail.join(ROOTFS), "jail-disk").unwrap();
    let sysfs_error =
        |_: &nix::sys::stat::FileStat| Err(artifact_fs::error(std::io::Error::other("sysfs EIO")));

    // Fail-closed callers propagate the lookup error.
    assert!(matches!(
        read_jail_rootfs(&jail, sysfs_error).unwrap(),
        JailRootfs::UnresolvedBacking { .. }
    ));

    // A resolved composite refuses a snapshot holding its COW even if renamed/nested.
    let cow_holder = snapshots.join("d-1m-20990101T000500Z");
    std::fs::create_dir_all(cow_holder.join("nested")).unwrap();
    std::fs::write(cow_holder.join(ROOTFS), "other-origin").unwrap();
    std::fs::write(cow_holder.join("nested/moved-cow.bin"), "live-cow").unwrap();
    let cow_id = file_identity(
        &File::open(cow_holder.join("nested")).unwrap(),
        "moved-cow.bin",
    )
    .unwrap()
    .unwrap();
    let composite = super::super::encrypted_attempt::Backings {
        origin: (0, 0),
        cow: cow_id,
    };
    assert_eq!(
        code(delete_unless_booted_with(
            &jail,
            &cow_holder,
            |_| Ok(Some(composite)),
            |_| unreachable!()
        )),
        tonic::Code::FailedPrecondition
    );
    assert!(cow_holder.join("nested/moved-cow.bin").exists());
    std::fs::remove_dir_all(&cow_holder).unwrap();

    // Valid non-attempt and canonical GC staging names pass the name filter, but
    // plain directories (not read-only btrfs subvolumes) stay fail-closed.
    let gc_id = "019a0000-0000-7000-8000-000000000001";
    for name in [
        "d-1m-20990101T000000Z".to_owned(),
        format!("d-operation-runtime-upgrade-{gc_id}"),
        format!(".gc-pending-{gc_id}"),
        format!("d-1m-20990101T000000Z.gc-pending-{gc_id}"),
    ] {
        let dir = snapshots.join(&name);
        assert!(is_provably_non_attempt_snapshot(&dir), "{name}");
        std::fs::create_dir(&dir).unwrap();
        std::fs::write(dir.join(ROOTFS), "disk").unwrap();
        delete_unless_booted_with(&jail, &dir, sysfs_error, |_| unreachable!()).unwrap_err();
        assert!(dir.join(ROOTFS).exists(), "{name}");
    }

    // Attempt, attempt-GC, non-canonical/suspend staging, reserved, invalid, and
    // unnormalized paths never qualify for degraded fallback.
    let rejected = [
        snapshots.join(format!("d-operation-restore-upgrade-{ATTEMPT}")),
        snapshots.join(format!(
            "d-operation-restore-upgrade-{ATTEMPT}.gc-pending-{gc_id}"
        )),
        snapshots.join("D-OPERATION-RESTORE-UPGRADE-0193d1f4-8e2a-7c00-8000-000000000099"),
        snapshots.join("d-operation-restore-upgrade-not-a-uuid"),
        snapshots.join("restore-upgrade-0193d1f4"),
        snapshots.join("att-0193d1f4"),
        snapshots.join("ATT-0193d1f5"),
        snapshots.join("instance"),
        snapshots.join(SNAPSHOTS),
        snapshots.join(".hidden"),
        snapshots.join(".gc-pending-123"),
        snapshots.join(format!(".gc-pending-{}", gc_id.to_uppercase())),
        snapshots.join(format!(".suspend-gc-pending-{gc_id}")),
        snapshots.join("not valid name"),
        root.join("d-1m-20990101T000000Z"),
        PathBuf::from(format!("{}/d-1m-20990101T000000Z/", snapshots.display())),
        snapshots.join(".").join("d-1m-20990101T000000Z"),
        snapshots
            .join("..")
            .join(SNAPSHOTS)
            .join("d-1m-20990101T000000Z"),
        PathBuf::from("snapshots/d-1m-20990101T000000Z"),
        snapshots.join(OsStr::from_bytes(b"d-1m-\xff")),
    ];
    for path in &rejected {
        assert!(
            !is_provably_non_attempt_snapshot(path),
            "{}",
            path.display()
        );
        assert!(
            refuse_if_booted_at(&jail, path, sysfs_error).is_err(),
            "{}",
            path.display()
        );
    }

    // A failed jail lookup itself always refuses.
    let untouched = snapshots.join("d-1m-20990101T000200Z");
    std::fs::create_dir(&untouched).unwrap();
    delete_unless_booted_with(
        &failing_lookup(&temp),
        &untouched,
        sysfs_error,
        |_| unreachable!(),
    )
    .unwrap_err();
    assert!(untouched.exists());
}

#[test]
fn loop_partition_inventory_fails_closed_when_incomplete() {
    let temp = tempfile::tempdir().unwrap();
    let (dev, partitions) = (temp.path().join("dev"), temp.path().join("partitions"));
    std::fs::create_dir(&dev).unwrap();
    let check = |req,
                 inspect: fn(&Path, u64) -> std::io::Result<Option<FileIdentity>>,
                 m: fn(FileIdentity) -> bool| {
        no_loop_backs_in(&partitions, &dev, req, inspect, m)
    };
    let none = |_: &Path, _: u64| Ok(None);

    // Missing, malformed header, or orphan partition without whole loop disk fails closed.
    assert!(!check(false, none, |_| false));
    for bad in [
        "garbage\n7 0 8 loop0\n",
        "major minor  #blocks  name\n\n7 1 8 loop0p1\n",
    ] {
        std::fs::write(&partitions, bad).unwrap();
        assert!(!check(false, none, |_| false), "{bad}");
    }

    // Empty loop list fails closed when the jail rootfs is a block device.
    std::fs::write(&partitions, "major minor  #blocks  name\n\n8 0 100 sda\n").unwrap();
    assert!(!check(true, none, |_| false));
    assert!(check(false, none, |_| false));

    // Missing /dev/loopN fails closed; matching backing refuses; unrelated loops allow.
    std::fs::write(
        &partitions,
        "major minor  #blocks  name\n\n7 0 8 loop0\n7 5 8 loop5\n",
    )
    .unwrap();
    let missing_loop5 = |p: &Path, _: u64| {
        if p.ends_with("loop5") {
            Err(std::io::Error::from(std::io::ErrorKind::NotFound))
        } else {
            Ok(Some((1, 2)))
        }
    };
    let by_minor = |_: &Path, minor: u64| Ok(Some((10, minor)));
    assert!(!check(true, missing_loop5, |_| false));
    assert!(!check(true, by_minor, |id| id == (10, 5)));
    assert!(check(true, by_minor, |id| id == (99, 99)));
}

#[cfg(target_os = "linux")]
#[test]
fn incomplete_sysfs_metadata_fails_closed() {
    use super::super::encrypted_attempt::{Backings, composite_backings_in};

    let temp = tempfile::tempdir().unwrap();
    let sysfs = temp.path();
    let rdev = nix::sys::stat::makedev(253, 9);
    let dev_dir = sysfs.join("dev/block/253:9");
    let no_loop = |_: &str, _: u64| Ok(None);

    // Missing sysfs node -> Err; non-dm block -> Ok(None); dm/ without name -> Err;
    // non-sbxroot dm -> Ok(None); empty slaves -> Err.
    composite_backings_in(sysfs, rdev, no_loop).unwrap_err();
    std::fs::create_dir_all(&dev_dir).unwrap();
    assert_eq!(composite_backings_in(sysfs, rdev, no_loop).unwrap(), None);
    std::fs::create_dir_all(dev_dir.join("dm")).unwrap();
    composite_backings_in(sysfs, rdev, no_loop).unwrap_err();
    std::fs::write(dev_dir.join("dm/name"), "other-vg-lv\n").unwrap();
    assert_eq!(composite_backings_in(sysfs, rdev, no_loop).unwrap(), None);
    std::fs::write(dev_dir.join("dm/name"), "sbxroot-test\n").unwrap();
    std::fs::create_dir_all(dev_dir.join("slaves")).unwrap();
    composite_backings_in(sysfs, rdev, no_loop).unwrap_err();

    // Warm-pool sbxroot-* needs valid sysfs `dev` numbers and live bare loops.
    for (loop_name, dev_num) in [("loop1", "7:1\n"), ("loop2", "7:2\n")] {
        let dir = sysfs.join("class/block").join(loop_name);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dev_dir.join("slaves").join(loop_name), "").unwrap();
        std::fs::write(dir.join("dev"), dev_num).unwrap();
    }
    let only_loop1 = |n: &str, d: u64| {
        Ok((n == "loop1" && d == nix::sys::stat::makedev(7, 1)).then_some((1, 10)))
    };
    let map_loops = |n: &str, d: u64| match (n, d) {
        ("loop1", x) if x == nix::sys::stat::makedev(7, 1) => Ok(Some((1, 10))),
        ("loop2", x) if x == nix::sys::stat::makedev(7, 2) => Ok(Some((1, 20))),
        ("loop3", x) if x == nix::sys::stat::makedev(7, 3) => Ok(Some((2, 30))),
        _ => Ok(None),
    };
    assert_eq!(composite_backings_in(sysfs, rdev, map_loops).unwrap(), None);
    composite_backings_in(sysfs, rdev, only_loop1).unwrap_err();
    std::fs::write(sysfs.join("class/block/loop1/dev"), "bad\n").unwrap();
    composite_backings_in(sysfs, rdev, map_loops).unwrap_err();
    std::fs::write(sysfs.join("class/block/loop1/dev"), "7:1\n").unwrap();

    // Encrypted sbxroot-* (origin + -cow crypt leg): missing crypt loop `dev` or detached -> Err.
    std::fs::remove_file(dev_dir.join("slaves/loop2")).unwrap();
    let cow = sysfs.join("class/block/dm-10");
    std::fs::create_dir_all(cow.join("dm")).unwrap();
    std::fs::create_dir_all(cow.join("slaves")).unwrap();
    std::fs::write(cow.join("dm/name"), "sbxroot-test-cow\n").unwrap();
    std::fs::write(cow.join("slaves/loop3"), "").unwrap();
    std::fs::write(dev_dir.join("slaves/dm-10"), "").unwrap();
    composite_backings_in(sysfs, rdev, map_loops).unwrap_err();
    std::fs::create_dir_all(sysfs.join("class/block/loop3")).unwrap();
    std::fs::write(sysfs.join("class/block/loop3/dev"), "7:3\n").unwrap();
    composite_backings_in(sysfs, rdev, only_loop1).unwrap_err();
    assert_eq!(
        composite_backings_in(sysfs, rdev, map_loops).unwrap(),
        Some(Backings {
            origin: (1, 10),
            cow: (2, 30),
        })
    );
}

#[test]
fn composite_booted_checks_require_both_backings_and_refuse_plaintext_adoption() {
    use super::super::encrypted_attempt::Backings;

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let disk = AttemptDisk::parse(SANDBOX, ATTEMPT).unwrap();
    let (instance_path, clone_path) = (
        root.join("instance"),
        root.join(SNAPSHOTS).join(disk.snapshot_name()),
    );
    std::fs::create_dir_all(&instance_path).unwrap();
    std::fs::create_dir_all(&clone_path).unwrap();
    std::fs::write(instance_path.join(ROOTFS), "inst-origin").unwrap();
    std::fs::write(clone_path.join(ROOTFS), "clone-origin").unwrap();
    std::fs::write(clone_path.join(COW), "clone-cow").unwrap();

    let (sandbox, instance, clone) = (
        File::open(&root).unwrap(),
        File::open(&instance_path).unwrap(),
        File::open(&clone_path).unwrap(),
    );
    let inst_origin = file_identity(&instance, ROOTFS).unwrap().unwrap();
    let clone_origin = file_identity(&clone, ROOTFS).unwrap().unwrap();
    let clone_cow = file_identity(&clone, COW).unwrap().unwrap();

    let clone_composite = BootedFiles::Composite(Backings {
        origin: clone_origin,
        cow: clone_cow,
    });
    assert!(!clone_composite.matches_plaintext_disk(&clone).unwrap());
    assert!(
        BootedFiles::File(inst_origin)
            .matches_plaintext_disk(&instance)
            .unwrap()
    );
    assert!(
        !BootedFiles::File(clone_origin)
            .matches_plaintext_disk(&clone)
            .unwrap()
    );

    // Commit verification requires BOTH origin and cow for composites.
    assert!(clone_composite.matches_exact_disk(&clone).unwrap());
    let wrong_cow = BootedFiles::Composite(Backings {
        origin: clone_origin,
        cow: (clone_cow.0, clone_cow.1.wrapping_add(1)),
    });
    assert!(!wrong_cow.matches_exact_disk(&clone).unwrap());
    assert!(
        !BootedFiles::File(clone_origin)
            .matches_exact_disk(&clone)
            .unwrap()
    );

    // Capture refuses any composite that doesn't match BOTH instance files,
    // including a replaced COW with no snapshots/, and allows an exact match.
    let split = BootedFiles::Composite(Backings {
        origin: inst_origin,
        cow: clone_cow,
    });
    assert_eq!(
        code(refuse_resident_trial_booted(&sandbox, split)),
        tonic::Code::FailedPrecondition
    );
    std::fs::write(instance_path.join(COW), "inst-cow").unwrap();
    let inst_cow = file_identity(&instance, COW).unwrap().unwrap();
    std::fs::remove_dir_all(root.join(SNAPSHOTS)).unwrap();
    assert_eq!(
        code(refuse_resident_trial_booted(&sandbox, split)),
        tonic::Code::FailedPrecondition
    );
    refuse_resident_trial_booted(
        &sandbox,
        BootedFiles::Composite(Backings {
            origin: inst_origin,
            cow: inst_cow,
        }),
    )
    .unwrap();
}

#[test]
#[ignore = "requires root and an explicitly supplied disposable btrfs fixture directory"]
fn a_renamed_writable_trial_refuses_when_backing_lookup_fails() {
    let Some(fx) = Fixture::new() else { return };
    let jail = fx.root.join("jail");
    std::fs::create_dir(&jail).unwrap();
    std::fs::write(jail.join(ROOTFS), "jail-disk").unwrap();
    let sysfs_error =
        |_: &nix::sys::stat::FileStat| Err(artifact_fs::error(std::io::Error::other("sysfs EIO")));
    let del_err = |p: &Path| delete_unless_booted_with(&jail, p, sysfs_error, |_| unreachable!());
    let del_ok = |p: &Path| delete_unless_booted_with(&jail, p, |_| Ok(None), |_| unreachable!());

    // Writable subvolume stays fail-closed across renames and instance/ mutations.
    fx.make_clone(false);
    let moved = fx.root.join("snapshots/renamed-trial");
    std::fs::rename(fx.clone_path(), &moved).unwrap();
    del_err(&moved).unwrap_err();

    let (instance_path, stashed) = (fx.root.join("instance"), fx.root.join("instance-stashed"));
    std::fs::rename(&instance_path, &stashed).unwrap();
    del_err(&moved).unwrap_err();
    std::fs::create_dir(&instance_path).unwrap();
    del_err(&moved).unwrap_err();
    std::fs::remove_dir(&instance_path).unwrap();
    btrfs::create(&fx.sandbox, OsStr::new("instance")).unwrap();
    del_err(&moved).unwrap_err();
    artifact_fs::remove_at(&fx.sandbox, OsStr::new("instance")).unwrap();
    std::fs::rename(&stashed, &instance_path).unwrap();

    // Plain directory wrapping a moved writable trial stays fail-closed.
    let wrapper = fx.root.join("snapshots/d-1m-20990101T000200Z");
    std::fs::create_dir(&wrapper).unwrap();
    std::fs::rename(&moved, wrapper.join("trial")).unwrap();
    del_err(&wrapper).unwrap_err();
    std::fs::rename(wrapper.join("trial"), &moved).unwrap();
    std::fs::remove_dir(&wrapper).unwrap();

    // Read-only subvolume STILL stays fail-closed while a live loop backs a file inside it.
    std::fs::write(moved.join(ROOTFS), vec![0u8; 4096]).unwrap();
    let moved_fd = trusted_paths::open_directory(&moved).unwrap();
    let backing = crate::device_backing::Backing::open_pinned(
        moved_fd.try_clone().unwrap(),
        OsStr::new(ROOTFS),
    )
    .unwrap();
    let live_loop = crate::device_backing::LoopDevice::attach(&backing, false).unwrap();
    btrfs::set_readonly(&moved_fd, true).unwrap();
    del_err(&moved).unwrap_err();
    drop((live_loop, backing));
    btrfs::set_readonly(&moved_fd, false).unwrap();

    // Read-only subvolume holding a nested subvolume refuses degraded delete,
    // while resolved delete reclaims unrelated retained send-source bundles and
    // still refuses a booted subvolume nested or swapped into a child path.
    let outer = fx.root.join("snapshots/d-1m-20990101T000300Z");
    btrfs::create(&fx.snapshots(), OsStr::new("d-1m-20990101T000300Z")).unwrap();
    let outer_fd = trusted_paths::open_directory(&outer).unwrap();
    btrfs::snapshot(&fx.instance(), &outer_fd, OsStr::new("nested"), false).unwrap();
    btrfs::set_readonly(&outer_fd, true).unwrap();
    assert_eq!(code(del_err(&outer)), tonic::Code::FailedPrecondition);
    assert!(outer.join("nested").exists() && del_ok(&outer).unwrap() && !outer.exists());

    let gc_id = "019a0000-0000-7000-8000-000000000001";
    let retired = fx
        .root
        .join(format!("snapshots/.suspend-gc-pending-{gc_id}"));
    let bundle = retired.join("rootfs.btrfs-source");
    std::fs::create_dir_all(&bundle).unwrap();
    let bundle_fd = trusted_paths::open_directory(&bundle).unwrap();
    for sub in ["parent", "source"] {
        btrfs::snapshot(&fx.instance(), &bundle_fd, OsStr::new(sub), true).unwrap();
    }
    assert!(del_ok(&retired).unwrap() && !retired.exists());

    let swap_parent = fx.root.join("snapshots/d-1m-20990101T000400Z");
    std::fs::create_dir_all(swap_parent.join("child")).unwrap();
    let moved_id = file_identity(&moved_fd, ROOTFS).unwrap();
    let checked = refuse_if_booted_from(moved_id, &swap_parent)
        .unwrap()
        .unwrap();
    std::fs::remove_dir(swap_parent.join("child")).unwrap();
    std::fs::rename(&moved, swap_parent.join("child")).unwrap();
    assert_eq!(
        code(remove_checked(&checked, &swap_parent.join("child"))),
        tonic::Code::FailedPrecondition
    );
    assert!(swap_parent.join("child").join(ROOTFS).exists());
    std::fs::rename(swap_parent.join("child"), &moved).unwrap();
    std::fs::remove_dir(&swap_parent).unwrap();

    // Single read-only non-attempt snapshot & canonical GC staging entries refuse nested
    // subpath removal and delete cleanly as a whole subvolume when backing lookup fails.
    for name in [
        "d-1m-20990101T000000Z".to_owned(),
        format!(".gc-pending-{gc_id}"),
        format!("d-1m-20990101T000000Z.gc-pending-{gc_id}"),
    ] {
        let sealed = fx.root.join(SNAPSHOTS).join(&name);
        btrfs::snapshot(&fx.instance(), &fx.snapshots(), OsStr::new(&name), true).unwrap();
        let checked = refuse_if_booted_at(&jail, &sealed, sysfs_error)
            .unwrap()
            .unwrap();
        assert_eq!(
            code(remove_checked(&checked, &sealed.join(ROOTFS))),
            tonic::Code::FailedPrecondition
        );
        assert!(
            sealed.exists() && del_err(&sealed).unwrap() && !sealed.exists(),
            "{name}"
        );
    }

    artifact_fs::remove_at(&fx.snapshots(), OsStr::new("renamed-trial")).unwrap();
    artifact_fs::remove_at(&fx.sandbox, OsStr::new("instance")).unwrap();
}

/// Encrypted composite over a pending clone bound into `jail/rootfs.ext4`:
/// resolves both backings, blocks delete/capture/plaintext-adoption, and lets
/// an unrelated read-only non-attempt snapshot delete under sysfs failure.
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "current_thread")]
#[ignore = "requires root with loop/dm-crypt and an explicitly supplied disposable btrfs fixture"]
async fn an_encrypted_composite_over_a_pending_clone_blocks_delete_and_capture() {
    let Some(fx) = Fixture::new() else { return };
    let sandbox_id = pplx_space_sandbox_model::SandboxId::new();
    let clone = fx.make_clone(false);
    let clone_path = fx.clone_path();
    let origin_path = clone_path.join(ROOTFS);
    std::fs::OpenOptions::new()
        .write(true)
        .open(&origin_path)
        .unwrap()
        .set_len(32 * MIB as u64)
        .unwrap();
    let dek = [0x42u8; 32];
    let prepared = crate::rootfs_dmcrypt::prepare(crate::rootfs_dmcrypt::PrepareParams {
        sandbox_id,
        origin_path: origin_path.clone(),
        cow_path: clone_path.join(COW),
        restore_cow_source: None,
        rootfs_size_bytes: 0,
        dek: &dek,
    })
    .await
    .unwrap();

    let (jail, jail_rootfs, mut mounted) = (
        fx.root.join("jail"),
        fx.root.join("jail").join(ROOTFS),
        false,
    );
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        std::fs::create_dir(&jail).unwrap();
        std::fs::write(&jail_rootfs, b"").unwrap();
        nix::mount::mount(
            Some(&prepared.mapper_path),
            &jail_rootfs,
            None::<&str>,
            nix::mount::MsFlags::MS_BIND,
            None::<&str>,
        )
        .unwrap();
        mounted = true;

        let booted = booted_files_at(&jail).unwrap().unwrap();
        assert_eq!(
            booted,
            BootedFiles::Composite(super::super::encrypted_attempt::Backings {
                origin: file_identity(&clone, ROOTFS).unwrap().unwrap(),
                cow: file_identity(&clone, COW).unwrap().unwrap(),
            })
        );
        assert_eq!(
            code(delete_unless_booted(&jail, &clone_path, |_| unreachable!())),
            tonic::Code::FailedPrecondition
        );
        assert!(clone_path.exists());
        assert_eq!(
            code(refuse_resident_trial_at(&jail, &fx.root)),
            tonic::Code::FailedPrecondition
        );
        assert_eq!(
            code(resident_boots_from_booted(
                &fx.sandbox,
                &fx.disk,
                Some(booted)
            )),
            tonic::Code::FailedPrecondition
        );

        let unrelated = fx.root.join("snapshots/d-1m-20990101T000900Z");
        btrfs::snapshot(
            &fx.instance(),
            &fx.snapshots(),
            OsStr::new("d-1m-20990101T000900Z"),
            true,
        )
        .unwrap();
        let sysfs_error = |_: &nix::sys::stat::FileStat| {
            Err(artifact_fs::error(std::io::Error::other("sysfs EIO")))
        };
        assert!(
            delete_unless_booted_with(&jail, &unrelated, sysfs_error, |_| unreachable!()).unwrap()
        );
        assert!(!unrelated.exists());
    }));

    if mounted {
        unmount(&jail_rootfs);
    }
    crate::rootfs_dmcrypt::release(&sandbox_id, &origin_path)
        .await
        .unwrap();
    fx.remove_subvolumes();
    if let Err(payload) = result {
        std::panic::resume_unwind(payload);
    }
}
